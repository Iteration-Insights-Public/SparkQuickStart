"""
_wrapper_checks.py — the structural checks behind F247's wrapper contract.

Contains: step_takers_problems (a class that holds a step implements CompositeStep),
    orchestrator_wrapper_problems (orchestrator.py reaches inside no wrapper),
    service_assignment_problems (services are set only by inject_services),
    composite_lifecycle_problems (a composite owns no lifecycle, a transformer is no composite)
    and instance_protocol_member_problems (the protocol's members live on the class).
Does NOT contain: the tests that run them on the package (test_transformer_contract.py) or
    their mutations and controls (test_wrapper_checks.py).

Each reads source text as an AST. What they cannot see, by construction: names and attributes
built at runtime (a variable holding ``"_spark"``, ``exec``, ``importlib``), unannotated or
``Any``-typed parameters, members set on a class after its body, and code in another module
that ``orchestrator.py`` imports. Each was found by the check-adversary (F247) and is left to
review.
"""
from __future__ import annotations

import ast
import re
from collections.abc import Iterator

__all__ = [
    "composite_lifecycle_problems",
    "instance_protocol_member_problems",
    "orchestrator_wrapper_problems",
    "service_assignment_problems",
    "step_takers_problems",
]

WRAPPER_NAMES = frozenset({"ConditionalTransformer", "ConditionalSourceTransformer"})
# A wrapper's inner-step attributes and the protocol's own questions; reserved names in
# orchestrator.py, which asks them only through steps.py's resolver (a one-level
# `t.active_step()` there would bring back the nested-wrapper defects).
INNER_ATTRIBUTES = frozenset({
    "_transformer", "selected_source", "sources", "_source_if_true", "_source_if_false",
    "possible_steps", "active_step",
})
SERVICES = frozenset({"_spark", "_adapter", "_logger", "_metrics_collector", "_stage_index"})
_PROTOCOL_MEMBERS = ("kind", "possible_steps", "active_step")
_STEP_NAME = re.compile(r"(Transformer|CompositeStep)$")
_NOT_AN_INSTANCE = frozenset({"type", "Type", "Callable", "Literal", "ClassVar"})


# ── shared ────────────────────────────────────────────────────────────────────────────────


def _const_str(node: ast.AST | None) -> str | None:
    """The string *node* always evaluates to, for a literal, a placeholder-free f-string or a
    ``+`` of those; else ``None``."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr) and all(isinstance(v, ast.Constant) for v in node.values):
        return "".join(str(v.value) for v in node.values)  # type: ignore[union-attr]
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = _const_str(node.left), _const_str(node.right)
        return None if left is None or right is None else left + right
    return None


def _docstrings(tree: ast.AST) -> set[int]:
    found = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            body = node.body
            if body and isinstance(body[0], ast.Expr) and isinstance(body[0].value, ast.Constant):
                found.add(id(body[0].value))
    return found


def _scopes(tree: ast.AST) -> dict[int, tuple[str, ...]]:
    """Each node's chain of enclosing class and function *bodies*, outermost first.

    A function's decorators, defaults and annotations run in the enclosing scope, so they
    carry the enclosing chain, not the function's own name.
    """
    chains: dict[int, tuple[str, ...]] = {}

    def visit(node: ast.AST, chain: tuple[str, ...]) -> None:
        chains[id(node)] = chain
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            body = (*chain, node.name)
            for field, value in ast.iter_fields(node):
                children = value if isinstance(value, list) else [value]
                for child in children:
                    if isinstance(child, ast.AST):
                        visit(child, body if field == "body" else chain)
            return
        for child in ast.iter_child_nodes(node):
            visit(child, chain)

    visit(tree, ())
    return chains


# ── 1. a class that holds a step implements CompositeStep ─────────────────────────────────


def _dotted(module: str) -> str:
    path = module.removesuffix(".py").replace("/", ".")
    return path.split("src.", 1)[-1].removesuffix(".__init__")


def _names_a_step(node: ast.AST | None, aliases: dict[str, ast.expr], depth: int = 0) -> bool:
    """Whether an annotation names a step instance: a ``...Transformer`` or ``CompositeStep``,
    through unions, containers, string annotations and module aliases; not inside ``type[...]``,
    ``Callable[...]`` or ``Literal[...]``."""
    if node is None or depth > 10:
        return False
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        try:
            return _names_a_step(ast.parse(node.value, mode="eval").body, aliases, depth + 1)
        except SyntaxError:
            return False
    if isinstance(node, ast.Subscript):
        head = node.value.id if isinstance(node.value, ast.Name) else (
            node.value.attr if isinstance(node.value, ast.Attribute) else "")
        if head in _NOT_AN_INSTANCE:
            return False
        return _names_a_step(node.value, aliases, depth + 1) or _names_a_step(node.slice, aliases, depth + 1)
    if isinstance(node, ast.Name):
        if node.id in aliases:
            return _names_a_step(aliases[node.id], aliases, depth + 1)
        return bool(_STEP_NAME.search(node.id))
    if isinstance(node, ast.Attribute):
        return bool(_STEP_NAME.search(node.attr))
    return any(_names_a_step(child, aliases, depth + 1) for child in ast.iter_child_nodes(node))


def _module_aliases(tree: ast.Module) -> dict[str, ast.expr]:
    """Module-level ``Alias = X`` and ``T = TypeVar("T", bound=X)``: the name and what it stands for."""
    aliases: dict[str, ast.expr] = {}
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
            value = stmt.value
            if isinstance(value, ast.Call) and getattr(value.func, "id", getattr(value.func, "attr", "")) == "TypeVar":
                bound = next((k.value for k in value.keywords if k.arg == "bound"), None)
                if bound is not None:
                    aliases[stmt.targets[0].id] = bound
            elif isinstance(value, (ast.Name, ast.Attribute, ast.Subscript, ast.BinOp, ast.Constant)):
                aliases[stmt.targets[0].id] = value
    return aliases


def _class_statements(cls: ast.ClassDef) -> Iterator[ast.stmt]:
    """The statements of *cls*'s body, through ``if``/``try``/``with`` blocks, not into nested
    functions or classes."""
    stack: list[ast.stmt] = list(cls.body)
    while stack:
        stmt = stack.pop(0)
        yield stmt
        if isinstance(stmt, (ast.If, ast.Try, ast.With, ast.For, ast.While)):
            for field in ("body", "orelse", "finalbody", "handlers"):
                for child in getattr(stmt, field, []):
                    stack.extend(child.body if isinstance(child, ast.ExceptHandler) else [child])


def _own_members(cls: ast.ClassDef) -> set[str]:
    found: set[str] = set()
    for stmt in _class_statements(cls):
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
            found.add(stmt.name)
            continue
        if isinstance(stmt, ast.AnnAssign):
            targets, value = [stmt.target], stmt.value
            if value is None:  # a bare annotation creates no attribute
                continue
        elif isinstance(stmt, ast.Assign):
            targets, value = stmt.targets, stmt.value
        else:
            continue
        names: list[tuple[str, ast.expr]] = []
        for target in targets:
            if isinstance(target, ast.Name):
                names.append((target.id, value))
            elif isinstance(target, (ast.Tuple, ast.List)):
                values = value.elts if isinstance(value, (ast.Tuple, ast.List)) else [value] * len(target.elts)
                names += [(t.id, v) for t, v in zip(target.elts, values) if isinstance(t, ast.Name)]
        for name, val in names:
            if name == "kind":
                if _const_str(val) is not None:
                    found.add(name)
            elif not (isinstance(val, ast.Constant)):  # None or a literal is not a method
                found.add(name)
    return found


def _is_protocol(cls: ast.ClassDef) -> bool:
    return any((b.id if isinstance(b, ast.Name) else getattr(b, "attr", "")) == "Protocol"
               for b in (getattr(base, "value", base) for base in cls.bases))


def _step_parameters(cls: ast.ClassDef, functions: dict[str, ast.FunctionDef]) -> list[ast.arg]:
    """Every parameter of every constructor *cls* defines: each ``__init__``/``__new__`` in its
    body (through ``if``/``try``), one bound by ``__init__ = f``, and a dataclass's or
    ``NamedTuple``'s fields."""
    params: list[ast.arg] = []
    for stmt in _class_statements(cls):
        if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)) and stmt.name in ("__init__", "__new__"):
            a = stmt.args
            params += [*a.posonlyargs, *a.args, *a.kwonlyargs, *filter(None, (a.vararg, a.kwarg))]
        elif isinstance(stmt, ast.Assign) and any(isinstance(t, ast.Name) and t.id in ("__init__", "__new__")
                                                  for t in stmt.targets):
            if isinstance(stmt.value, ast.Name) and stmt.value.id in functions:
                a = functions[stmt.value.id].args
                params += [*a.posonlyargs, *a.args, *a.kwonlyargs, *filter(None, (a.vararg, a.kwarg))]
    decorated = any("dataclass" in ast.unparse(d) for d in cls.decorator_list)
    named_tuple = any("NamedTuple" in ast.unparse(b) for b in cls.bases)
    if decorated or named_tuple:
        params += [ast.arg(arg=s.target.id, annotation=s.annotation)
                   for s in cls.body if isinstance(s, ast.AnnAssign) and isinstance(s.target, ast.Name)]
    return params


def step_takers_problems(files: list[tuple[str, str]]) -> list[str]:
    """A class whose constructor takes a step must implement ``CompositeStep`` (F247).

    *files* holds (module path, source text) for every package file. A parameter takes a
    step when its annotation names a ``...Transformer`` or ``CompositeStep`` instance (see
    ``_names_a_step``). The class must define ``kind`` (a string), ``possible_steps`` and
    ``active_step`` in its body or a base resolved in its own module or through its imports;
    a ``Protocol``'s stubs do not count.
    """
    parsed = {module: ast.parse(text) for module, text in files}
    by_dotted = {_dotted(m): m for m in parsed}
    classes = {m: {n.name: n for n in ast.walk(t) if isinstance(n, ast.ClassDef)} for m, t in parsed.items()}
    imports: dict[str, dict[str, tuple[str, str]]] = {}
    for module, tree in parsed.items():
        table: dict[str, tuple[str, str]] = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                for alias in node.names:
                    table[alias.asname or alias.name] = (node.module, alias.name)
        imports[module] = table

    def resolve(module: str, base: ast.expr) -> tuple[str, ast.ClassDef] | None:
        base = base.value if isinstance(base, ast.Subscript) else base
        name = base.id if isinstance(base, ast.Name) else getattr(base, "attr", None)
        if name is None:
            return None
        if isinstance(base, ast.Name) and name in classes[module]:
            return module, classes[module][name]
        source = imports[module].get(name)
        if source and source[0] in by_dotted and source[1] in classes[by_dotted[source[0]]]:
            other = by_dotted[source[0]]
            return other, classes[other][source[1]]
        return None

    def members(module: str, cls: ast.ClassDef, seen: frozenset[int] = frozenset()) -> set[str]:
        if _is_protocol(cls) or id(cls) in seen:
            return set()
        found = _own_members(cls)
        for base in cls.bases:
            hit = resolve(module, base)
            if hit is not None:
                found |= members(*hit, seen | {id(cls)})
        return found

    problems = []
    for module, tree in parsed.items():
        aliases = _module_aliases(tree)
        functions = {s.name: s for s in tree.body if isinstance(s, ast.FunctionDef)}
        for cls in (n for n in ast.walk(tree) if isinstance(n, ast.ClassDef)):
            if _is_protocol(cls):
                continue
            if not any(_names_a_step(p.annotation, aliases) for p in _step_parameters(cls, functions)):
                continue
            missing = sorted(set(_PROTOCOL_MEMBERS) - members(module, cls))
            if missing:
                problems.append(f"{module}.{cls.name} takes a step but lacks {missing}")
    return problems


# ── 2. orchestrator.py reaches inside no wrapper ──────────────────────────────────────────


def orchestrator_wrapper_problems(text: str) -> list[str]:
    """``orchestrator.py`` builds a wrapper in ``LoadOrchestrator.add_if``/``set_source`` and
    otherwise names none and reads no inner step (F247).

    Inside those two method bodies a wrapper may be imported (without renaming it) and called;
    anywhere else, a wrapper's name as code or as a string, an inner-step attribute (read or
    set, on any object: the names are reserved here), the same name as a string (``getattr``,
    ``attrgetter``, ``__dict__["..."]``, ``match`` patterns) or a ``global`` of a wrapper's name
    is reported.
    """
    tree = ast.parse(text)
    chains = _scopes(tree)
    docstrings = _docstrings(tree)
    builders = {("LoadOrchestrator", "add_if"), ("LoadOrchestrator", "set_source")}
    called = {id(n.func) for n in ast.walk(tree) if isinstance(n, ast.Call)}

    def in_builder(node: ast.AST) -> bool:
        return chains.get(id(node), ())[:2] in builders

    problems = []

    def report(node: ast.AST, what: str) -> None:
        problems.append(f"line {getattr(node, 'lineno', '?')}: {what}")

    for node in ast.walk(tree):
        if isinstance(node, (ast.Name, ast.Attribute)):
            name = node.id if isinstance(node, ast.Name) else node.attr
            if name in WRAPPER_NAMES and not (in_builder(node) and id(node) in called):
                report(node, f"names {name} outside a call in add_if/set_source")
            if isinstance(node, ast.Attribute) and node.attr in INNER_ATTRIBUTES:
                report(node, f"touches a wrapper's .{node.attr}")
        elif isinstance(node, ast.alias):
            if node.name in WRAPPER_NAMES and not (in_builder(node) and node.asname in (None, node.name)):
                report(node, f"imports {node.name} outside add_if/set_source, or renamed")
        elif isinstance(node, ast.Global) and set(node.names) & WRAPPER_NAMES:
            report(node, "declares a wrapper's name global")
        elif isinstance(node, ast.MatchClass):
            for attr in set(node.kwd_attrs) & INNER_ATTRIBUTES:
                report(node, f"matches a wrapper's {attr}")
        elif isinstance(node, ast.MatchMapping):
            for key in node.keys:
                if _const_str(key) in INNER_ATTRIBUTES:
                    report(node, f"matches {_const_str(key)!r}")
        elif isinstance(node, (ast.Constant, ast.JoinedStr, ast.BinOp)) and id(node) not in docstrings:
            value = _const_str(node)
            if value is None:
                continue
            if value in INNER_ATTRIBUTES:
                report(node, f"names {value!r} as a string")
            elif any(re.search(rf"\b{w}\b", value) for w in WRAPPER_NAMES) and not in_builder(node):
                report(node, f"names a wrapper in the string {value!r}")
    return sorted(set(problems))


# ── 3. services are set only by inject_services ───────────────────────────────────────────


def _own_self(tree: ast.AST) -> set[int]:
    """The ids of method nodes whose ``self`` is the instance: the first parameter, named
    ``self``, of a function defined directly in a class body, never rebound in it."""
    owners = set()
    for cls in (n for n in ast.walk(tree) if isinstance(n, ast.ClassDef)):
        for fn in cls.body:
            if not isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            params = [*fn.args.posonlyargs, *fn.args.args]
            if not params or params[0].arg != "self":
                continue
            rebound = any(
                (isinstance(n, ast.Name) and n.id == "self" and isinstance(n.ctx, ast.Store))
                or (isinstance(n, (ast.Global, ast.Nonlocal)) and "self" in n.names)
                for n in ast.walk(fn)
            )
            if not rebound:
                owners.add(id(fn))
    return owners


def _innermost_function(tree: ast.AST) -> dict[int, ast.AST | None]:
    found: dict[int, ast.AST | None] = {}

    def visit(node: ast.AST, fn: ast.AST | None) -> None:
        found[id(node)] = fn
        inner = node if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)) else fn
        for child in ast.iter_child_nodes(node):
            visit(child, inner)

    visit(tree, None)
    return found


def service_assignment_problems(files: list[tuple[str, str]]) -> list[str]:
    """A service attribute is set on an object other than the method's own ``self`` only in
    ``inject_services``, the module-level function of ``transformers/steps.py`` (F247).

    Read: plain, annotated, augmented, chained and unpacking assignments, ``for``/``with``/
    comprehension targets, ``del``; ``vars(x)[...]``, ``x.__dict__[...]`` and their
    ``.update(...)``; ``setattr``/``delattr`` by any spelling, ``x.__setattr__(...)``,
    ``object.__setattr__(x, ...)``, ``partial(setattr, ...)``; with a literal, a placeholder-free
    f-string or a ``+`` of literals for the name. A class setting a service on itself
    (``cls._spark``) or a fresh copy of itself is reported too: services come from the injector.
    """
    problems = []
    for module, text in files:
        tree = ast.parse(text)
        chains = _scopes(tree)
        owners = _own_self(tree)
        innermost = _innermost_function(tree)
        allowed_module = module.endswith("transformers/steps.py")

        def is_own(receiver: ast.expr, node: ast.AST, owners: set[int] = owners,
                   innermost: dict[int, ast.AST | None] = innermost) -> bool:
            return (isinstance(receiver, ast.Name) and receiver.id == "self"
                    and id(innermost.get(id(node))) in owners)

        def dict_of(expr: ast.expr) -> ast.expr | None:
            """The object whose instance dict *expr* is: ``vars(x)`` or ``x.__dict__``."""
            if isinstance(expr, ast.Call) and getattr(expr.func, "id", None) == "vars" and expr.args:
                return expr.args[0]
            if isinstance(expr, ast.Attribute) and expr.attr == "__dict__":
                return expr.value
            return None

        def foreign(target: ast.expr, node: ast.AST) -> list[str]:
            if isinstance(target, (ast.Tuple, ast.List)):
                return [a for t in target.elts for a in foreign(t, node)]
            if isinstance(target, ast.Starred):
                return foreign(target.value, node)
            if isinstance(target, ast.Attribute) and target.attr in SERVICES and not is_own(target.value, node):
                return [target.attr]
            if isinstance(target, ast.Subscript):
                owner = dict_of(target.value)
                key = _const_str(target.slice)
                if owner is not None and key in SERVICES and not is_own(owner, node):
                    return [key]
            return []

        for node in ast.walk(tree):
            hits: list[str] = []
            if isinstance(node, (ast.Assign, ast.Delete)):
                hits = [a for t in node.targets for a in foreign(t, node)]
            elif isinstance(node, (ast.AnnAssign, ast.AugAssign, ast.For, ast.AsyncFor, ast.comprehension)):
                hits = foreign(node.target, node)
            elif isinstance(node, ast.withitem) and node.optional_vars is not None:
                hits = foreign(node.optional_vars, node)
            elif isinstance(node, ast.Call):
                func = node.func
                fname = func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else ""
                args = node.args
                if fname in ("setattr", "delattr") and len(args) >= 2 and not is_own(args[0], node):
                    hits = [n for n in [_const_str(args[1])] if n in SERVICES]
                elif fname in ("__setattr__", "__delattr__") and isinstance(func, ast.Attribute):
                    unbound = (isinstance(func.value, ast.Name) and func.value.id in ("object", "type")) or (
                        isinstance(func.value, ast.Call) and getattr(func.value.func, "id", "") == "super")
                    if isinstance(func.value, ast.Call) and getattr(func.value.func, "id", "") == "super":
                        hits = []
                    elif unbound and len(args) >= 2 and not is_own(args[0], node):
                        hits = [n for n in [_const_str(args[1])] if n in SERVICES]
                    elif not unbound and args and not is_own(func.value, node):
                        hits = [n for n in [_const_str(args[0])] if n in SERVICES]
                elif fname == "partial" and args and getattr(args[0], "id", "") in ("setattr", "delattr"):
                    hits = [n for n in (_const_str(a) for a in args[1:]) if n in SERVICES]
                elif fname == "update" and isinstance(func, ast.Attribute):
                    owner = dict_of(func.value)
                    if owner is not None and not is_own(owner, node):
                        keys = [k.arg for k in node.keywords if k.arg]
                        keys += [_const_str(k) for a in args if isinstance(a, ast.Dict) for k in a.keys if k]
                        hits = [k for k in keys if k in SERVICES]
            for attr in hits:
                chain = chains.get(id(node), ())
                if not (allowed_module and chain[:1] == ("inject_services",)):
                    anchor = getattr(node, "target", None) or getattr(node, "optional_vars", None) or node
                    line = getattr(node, "lineno", None) or getattr(anchor, "lineno", "?")
                    problems.append(f"{module}:{line} sets .{attr} outside inject_services")
    return problems


# ── 4. a composite owns no lifecycle, and a transformer is no composite ───────────────────

_LIFECYCLE = ("before_run", "after_run", "_run", "_produce")
_PROTOCOL_KINDS = ("source", "process")


def composite_lifecycle_problems(classes: list[type], transformer_base: type,
                                 templates: dict[str, object]) -> list[str]:
    """Among *classes*, a transformer (a *transformer_base* subclass, virtual ones included)
    defines no ``possible_steps``/``active_step``, and a composite (a class with both and a
    ``kind`` of ``"source"`` or ``"process"``) defines no lifecycle hook and no template copied
    from a base (*templates*: name to the base's function), F247.

    Members provided only at runtime (an instance ``__getattr__``, a class built in a factory
    that never ran) are beyond it; ``instance_protocol_member_problems`` covers ``self.kind = ...``.
    """
    problems = []
    for cls in classes:
        own = vars(cls)
        if issubclass(cls, transformer_base):
            defined = sorted(m for m in ("possible_steps", "active_step") if m in own)
            if defined:
                problems.append(f"{cls.__module__}.{cls.__name__} is a transformer and defines {defined}")
            continue
        is_composite = (callable(getattr(cls, "possible_steps", None))
                        and callable(getattr(cls, "active_step", None))
                        and getattr(cls, "kind", None) in _PROTOCOL_KINDS)
        if not is_composite:
            continue
        hooks = sorted(m for m in _LIFECYCLE if m in own)
        copied = sorted(name for name, fn in templates.items() if own.get(name) is fn)
        if hooks or copied:
            problems.append(f"{cls.__module__}.{cls.__name__} is a composite and owns {hooks + copied}")
    return problems


def instance_protocol_member_problems(files: list[tuple[str, str]]) -> list[str]:
    """``kind``, ``possible_steps`` and ``active_step`` belong on a composite's class: one set
    on an instance (``self.kind = ...``, ``setattr(self, "kind", ...)``) makes a step a
    composite to ``isinstance`` while no class-level check can see it (F247)."""
    members = {"kind", "possible_steps", "active_step"}
    problems = []
    for module, text in files:
        for node in ast.walk(ast.parse(text)):
            targets: list[ast.expr] = []
            if isinstance(node, ast.Assign):
                targets = node.targets
            elif isinstance(node, (ast.AnnAssign, ast.AugAssign)):
                targets = [node.target]
            for target in targets:
                if isinstance(target, ast.Attribute) and target.attr in members and not (
                        isinstance(target.value, ast.Name) and target.value.id[:1].isupper()):
                    problems.append(f"{module}:{node.lineno} sets .{target.attr} on an instance")
            if (isinstance(node, ast.Call) and getattr(node.func, "id", "") == "setattr"
                    and len(node.args) >= 2 and _const_str(node.args[1]) in members):
                problems.append(f"{module}:{node.lineno} sets {_const_str(node.args[1])!r} on an instance")
    return problems

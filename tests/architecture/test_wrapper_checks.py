"""Mutations and controls for F247's three wrapper checks (`_wrapper_checks.py`).

Every bypass the check-adversary confirmed and a static check can see is a mutation here that
must be reported; every false alarm it found is a control that must stay clean. What is beyond a
static check is listed in `_wrapper_checks.py`'s header, not here. The checks also run on the
orchestrator and wrappers as they were before F247 (`_BEFORE`), which each must report.
"""
from __future__ import annotations

import textwrap

import pytest
from _wrapper_checks import (
    composite_lifecycle_problems,
    instance_protocol_member_problems,
    orchestrator_wrapper_problems,
    service_assignment_problems,
    step_takers_problems,
)

_STEPS = "src/spark_quick_start/orchestration/transformers/steps.py"
_STEPS_TEXT = '''
from typing import ClassVar, Protocol
class CompositeStep(Protocol):
    kind: ClassVar[str]
    def possible_steps(self): ...
    def active_step(self): ...
'''


def _src(text: str) -> str:
    return textwrap.dedent(text).strip() + "\n"


# ── step_takers_problems ──────────────────────────────────────────────────────────────────

_TAKER_MUTATIONS = {
    "plain": "class W:\n    def __init__(self, t: ProcessTransformer): ...",
    "B1 subclassing the protocol": (
        "from spark_quick_start.orchestration.transformers.steps import CompositeStep\n"
        "class W(CompositeStep):\n    def __init__(self, t: ProcessTransformer): ..."),
    "B2 bare annotations": ("class W:\n    kind: str\n    possible_steps: object\n    active_step: object\n"
                            "    def __init__(self, t: ProcessTransformer): ..."),
    "B3 members set to None": ("class W:\n    kind = None\n    possible_steps = None\n    active_step = None\n"
                               "    def __init__(self, t: ProcessTransformer): ..."),
    "B4 the last __init__ wins": ("class W:\n    def __init__(self, x: int): ...\n"
                                  "    def __init__(self, t: ProcessTransformer): ..."),
    "B5 __init__ bound to a function": ("def _init(self, t: ProcessTransformer): ...\n"
                                        "class W:\n    __init__ = _init"),
    "B5 __init__ under if": "class W:\n    if True:\n        def __init__(self, t: ProcessTransformer): ...",
    "B5 __new__": "class W:\n    def __new__(cls, t: ProcessTransformer): ...",
    "B6 dataclass field": "@dataclass\nclass W:\n    t: ProcessTransformer",
    "B6 NamedTuple field": "class W(NamedTuple):\n    t: ProcessTransformer",
    "B8 alias": "Step = ProcessTransformer\nclass W:\n    def __init__(self, t: Step): ...",
    "B8 TypeVar bound": ("T = TypeVar('T', bound=ProcessTransformer)\n"
                         "class W:\n    def __init__(self, t: T): ..."),
    "string Optional": "class W:\n    def __init__(self, t: 'Optional[ProcessTransformer]'): ...",
}

_GOOD = "    kind = 'process'\n    def possible_steps(self): ...\n    def active_step(self): ...\n"
_TAKER_CONTROLS = {
    "F1 a metrics type": "class W:\n    def __init__(self, m: TransformerMetrics): ...",
    "F1 a class, not an instance": "class W:\n    def __init__(self, c: type[ProcessTransformer]): ...",
    "F1 a callable over steps": "class W:\n    def __init__(self, h: Callable[[ProcessTransformer], None]): ...",
    "F1 a literal": "class W:\n    def __init__(self, k: Literal['Transformer']): ...",
    "F2 generic base": ("class B(Generic[T]):\n" + _GOOD +
                        "class W(B[ProcessTransformer]):\n    def __init__(self, t: ProcessTransformer): ..."),
    "F3 members under try": ("class W:\n    try:\n        kind = 'process'\n        def possible_steps(self): ...\n"
                             "        def active_step(self): ...\n    except Exception:\n        pass\n"
                             "    def __init__(self, t: ProcessTransformer): ..."),
    "F3 tuple assignment": ("def _a(self): ...\nclass W:\n    kind, possible_steps, active_step = 'p', _a, _a\n"
                            "    def __init__(self, t: ProcessTransformer): ..."),
    "a complete wrapper": "class W:\n" + _GOOD + "    def __init__(self, t: ProcessTransformer): ...",
}


@pytest.mark.parametrize("case", sorted(_TAKER_MUTATIONS))
def test_a_class_holding_a_step_without_the_protocol_is_reported(case):
    files = [(_STEPS, _STEPS_TEXT), ("src/spark_quick_start/m0.py", _TAKER_MUTATIONS[case])]
    assert [p for p in step_takers_problems(files) if "m0.py.W" in p], case


@pytest.mark.parametrize("case", sorted(_TAKER_CONTROLS))
def test_a_class_that_holds_no_step_or_implements_the_protocol_is_clean(case):
    files = [(_STEPS, _STEPS_TEXT), ("src/spark_quick_start/m0.py", _TAKER_CONTROLS[case])]
    assert step_takers_problems(files) == [], case


def test_bases_resolve_in_their_own_module_then_through_imports():
    """B7: a same-named class elsewhere does not lend its members; F2: an import alias does."""
    good_base = "class Base:\n" + _GOOD
    shadow = [("src/spark_quick_start/m0.py", good_base),
              ("src/spark_quick_start/m1.py",
               "class Base: pass\nclass W(Base):\n    def __init__(self, t: ProcessTransformer): ...")]
    assert step_takers_problems(shadow), "B7: m1's empty Base is W's base"
    aliased = [("src/spark_quick_start/m0.py", good_base),
               ("src/spark_quick_start/m1.py",
                ("from spark_quick_start.m0 import Base as B\n"
                 "class W(B):\n    def __init__(self, t: ProcessTransformer): ..."))]
    assert step_takers_problems(aliased) == []


# ── orchestrator_wrapper_problems ─────────────────────────────────────────────────────────

_BUILDERS = '''
class LoadOrchestrator:
    def add_if(self, p, t):
        from x.conditional import ConditionalTransformer
        return self.add(ConditionalTransformer(p, t))
'''

_ORCH_MUTATIONS = {
    "an inner attribute": "def f(t):\n    return t._transformer",
    "the old _unwrap": "def f(t):\n    if isinstance(t, ConditionalSourceTransformer):\n        return t.selected_source",
    "getattr with a literal": "def f(t):\n    return getattr(t, '_transformer', t)",
    "A1 match class pattern": "def f(t):\n    match t:\n        case object(_transformer=inner):\n            return inner",
    "A2 match mapping": "def f(t):\n    match t.__dict__:\n        case {'_transformer': inner}:\n            return inner",
    "A3 vars subscript": "def f(t):\n    return vars(t)['_transformer']",
    "A3 __dict__.get": "def f(t):\n    return t.__dict__.get('selected_source')",
    "A4 attrgetter": "import operator\ndef f(t):\n    return operator.attrgetter('_transformer')(t)",
    "A4 __getattribute__": "def f(t):\n    return object.__getattribute__(t, '_transformer')",
    "A4 f-string name": "def f(t):\n    return getattr(t, f'_transformer')",
    "A4 concatenated name": "def f(t):\n    return getattr(t, '_trans' + 'former')",
    "A5 a nested add_if": ("class LoadOrchestrator:\n    def _run(self, t):\n        def add_if():\n"
                           "            return isinstance(t, ConditionalTransformer)\n        return add_if()"),
    "A5 add_if on another class": "class Helper:\n    def add_if(self, t):\n        return isinstance(t, ConditionalTransformer)",
    "A6 decorator on add_if": ("class LoadOrchestrator:\n    @register(ConditionalTransformer)\n"
                               "    def add_if(self, p, t): ..."),
    "A6 default on add_if": "class LoadOrchestrator:\n    def add_if(self, p, t, W=cm.ConditionalTransformer): ...",
    "A7 the class name as a string": "def f(t):\n    return type(t).__name__ == 'ConditionalTransformer'",
    "A8 a string annotation": "def f(t: 'ConditionalTransformer'): ...",
    "B escape by renamed import": ("class LoadOrchestrator:\n    def set_source(self):\n"
                                   "        from x import ConditionalSourceTransformer as W\n        return W"),
    "B escape by global": ("class LoadOrchestrator:\n    def set_source(self):\n"
                           "        global ConditionalSourceTransformer\n"),
    "B escape by returning the class": ("class LoadOrchestrator:\n    def add_if(self):\n"
                                        "        from x import ConditionalTransformer\n        return ConditionalTransformer"),
    "B escape by a lambda": ("class LoadOrchestrator:\n    def add_if(self):\n"
                             "        from x import ConditionalTransformer\n"
                             "        self.is_w = lambda t: isinstance(t, ConditionalTransformer)"),
    "getattr on a module": "def f(tx):\n    return getattr(tx, 'ConditionalTransformer')",
    "a module constant": "_A = '_transformer'\ndef f(t):\n    return getattr(t, _A)",
    "a one-level active_step": "def f(t):\n    return t.active_step()",
    "a one-level possible_steps": "def f(t):\n    return list(t.possible_steps())",
}

_ORCH_CONTROLS = {
    "the builders": _BUILDERS,
    "the transformer list": "class LoadOrchestrator:\n    def f(self):\n        return self._transformers",
    "a docstring": '"""ConditionalTransformer and its _transformer are reached through steps.py."""',
    "a subscript of another dict": "def f(d):\n    return d['region']",
    "the resolver": ("from x.steps import active_leaves, possible_leaves\n"
                     "def f(ts):\n    return [l for t in ts for l in active_leaves(t)]"),
}


@pytest.mark.parametrize("case", sorted(_ORCH_MUTATIONS))
def test_reaching_inside_a_wrapper_is_reported(case):
    assert orchestrator_wrapper_problems(_src(_ORCH_MUTATIONS[case])), case


@pytest.mark.parametrize("case", sorted(_ORCH_CONTROLS))
def test_building_a_wrapper_and_unrelated_code_are_clean(case):
    assert orchestrator_wrapper_problems(_src(_ORCH_CONTROLS[case])) == [], case


def test_the_reserved_names_are_reserved_on_any_object():
    """A documented trade-off: `.sources` on another object is reported, so a context field of
    that name is read some other way in orchestrator.py."""
    assert orchestrator_wrapper_problems("def f(ctx):\n    return ctx.staging.sources\n")


# ── service_assignment_problems ───────────────────────────────────────────────────────────

_SERVICE_MUTATIONS = {
    "plain": "def f(t, x):\n    t._spark = x",
    "chained": "def f(t, x):\n    a = t._spark = x",
    "unpacking": "def f(t, x):\n    *t._spark, = [x]",
    "augmented": "def f(t):\n    t._stage_index += 1",
    "for target": "def f(ts):\n    for t._spark in ts: pass",
    "async for target": "async def f(ts):\n    async for t._spark in ts: pass",
    "with target": "def f(cm):\n    with cm as t._logger: pass",
    "with tuple target": "def f(cm):\n    with cm as (a, t._logger): pass",
    "comprehension target": "def f(xs):\n    [0 for t._spark in xs]",
    "free function with a self parameter": "def g(self, x):\n    self._spark = x",
    "self rebound": "class C:\n    def g(self, t, x):\n        self = t\n        self._spark = x",
    "self as a loop variable": "class C:\n    def g(self, ts, x):\n        for self in ts:\n            self._spark = x",
    "self in a lambda default": "def g(t, x):\n    (lambda self=t: setattr(self, '_spark', x))()",
    "vars subscript": "def f(t, x):\n    vars(t)['_spark'] = x",
    "__dict__ subscript": "def f(t, x):\n    t.__dict__['_logger'] = x",
    "__dict__.update keyword": "def f(t, x):\n    t.__dict__.update(_logger=x)",
    "vars().update dict": "def f(t, x):\n    vars(t).update({'_logger': x})",
    "bound __setattr__": "def f(t, x):\n    t.__setattr__('_spark', x)",
    "builtins.setattr": "import builtins\ndef f(t, x):\n    builtins.setattr(t, '_spark', x)",
    "object.__setattr__": "def f(t, x):\n    object.__setattr__(t, '_spark', x)",
    "partial(setattr)": "import functools\ndef f(t, x):\n    functools.partial(setattr, t, '_spark')(x)",
    "f-string name": "def f(t, x):\n    setattr(t, f'_spark', x)",
    "concatenated name": "def f(t, x):\n    setattr(t, '_sp' + 'ark', x)",
    "delattr": "def f(t):\n    delattr(t, '_spark')",
    "del": "def f(t):\n    del t._spark",
    "an injector elsewhere": "def inject_services(t, x):\n    t._spark = x",
    "an injector nested elsewhere": "def run(t, x):\n    def inject_services():\n        t._spark = x",
}

_SERVICE_CONTROLS = {
    "own attribute": "class C:\n    def __init__(self, x):\n        self._spark = x",
    "own setattr": "class C:\n    def f(self, x):\n        setattr(self, '_spark', x)",
    "super().__setattr__": "class C:\n    def f(self, x):\n        super().__setattr__('_spark', x)",
    "a read": "def f(t):\n    return getattr(t, '_spark', None)",
    "a longer name": "def f(t, x):\n    t._sparkx = x",
    "a keyword": "def f(x):\n    return g(_spark=x)",
    "a docstring": "def f():\n    '''t._spark = x'''",
}


@pytest.mark.parametrize("case", sorted(_SERVICE_MUTATIONS))
def test_a_service_set_outside_the_injector_is_reported(case):
    assert service_assignment_problems([("src/spark_quick_start/m0.py", _src(_SERVICE_MUTATIONS[case]))]), case


@pytest.mark.parametrize("case", sorted(_SERVICE_CONTROLS))
def test_an_object_setting_its_own_service_is_clean(case):
    assert service_assignment_problems([("src/spark_quick_start/m0.py", _src(_SERVICE_CONTROLS[case]))]) == [], case


def test_the_injector_may_set_services_and_its_helpers_too():
    text = "def inject_services(t, x):\n    t._spark = x\n    def h(u):\n        u._logger = x\n"
    assert service_assignment_problems([(_STEPS, text)]) == []


# ── the code before F247 is reported by each check ────────────────────────────────────────

_BEFORE = {
    "orchestrator": '''
class LoadOrchestrator:
    def run(self):
        def _unwrap(t):
            if isinstance(t, ConditionalTransformer):
                return t._transformer
            return t
''',
    "conditional": '''
class ConditionalTransformer(ProcessTransformer):
    def __init__(self, predicate, transformer: ProcessTransformer, label=None):
        self._transformer = transformer
    def _run(self, state, ctx):
        self._transformer._spark = self._spark
''',
}


def test_the_checks_report_the_code_before_f247():
    assert orchestrator_wrapper_problems(_src(_BEFORE["orchestrator"]))
    module = "src/spark_quick_start/orchestration/transformers/conditional.py"
    assert step_takers_problems([(module, _src(_BEFORE["conditional"]))])
    assert service_assignment_problems([(module, _src(_BEFORE["conditional"]))])


# ── composite_lifecycle_problems and instance_protocol_member_problems ────────────────────


def _lifecycle(*classes):
    from spark_quick_start.orchestration.transformers.base import (
        ProcessTransformer,
        SourceTransformer,
        _TransformerBase,
    )

    templates = {"__call__": ProcessTransformer.__call__, "produce": SourceTransformer.produce,
                 "before_run": _TransformerBase.before_run, "after_run": _TransformerBase.after_run}
    return composite_lifecycle_problems(list(classes), _TransformerBase, templates)


def test_a_transformer_defining_the_protocol_is_reported():
    """The old wrapper shape, wherever the class lives (B1: the check reads every module)."""
    from spark_quick_start.orchestration.transformers.base import ProcessTransformer

    class Old(ProcessTransformer):
        kind = "process"

        def _run(self, s, c):
            return s

        def possible_steps(self):
            return ()

        def active_step(self):
            return None

    assert _lifecycle(Old)


def test_a_virtual_transformer_composite_is_reported():
    """F2 of the adversary, kept as a mutation: registered, isinstance would say transformer."""
    from spark_quick_start.orchestration.transformers.base import _TransformerBase

    class Clean:
        kind = "process"

        def possible_steps(self):
            return ()

        def active_step(self):
            return None

    try:
        _TransformerBase.register(Clean)
        assert _lifecycle(Clean)
    finally:
        _TransformerBase._abc_registry_clear()  # type: ignore[attr-defined]


def test_a_composite_with_a_hook_or_a_copied_template_is_reported():
    """B4: lifecycle copied in without subclassing."""
    from spark_quick_start.orchestration.transformers.base import (
        ProcessTransformer,
        _TransformerBase,
    )

    class Copied:
        kind = "process"
        before_run = _TransformerBase.before_run
        __call__ = ProcessTransformer.__call__

        def possible_steps(self):
            return ()

        def active_step(self):
            return None

    class Hooked:
        kind = "source"

        def possible_steps(self):
            return ()

        def active_step(self):
            return None

        def after_run(self, ctx):
            return None

    assert _lifecycle(Copied) and _lifecycle(Hooked)


def test_the_real_wrappers_and_a_lookalike_are_clean():
    """F1: a class with the three names but no protocol kind is not a composite."""
    from spark_quick_start.orchestration.transformers.conditional import ConditionalTransformer
    from spark_quick_start.orchestration.transformers.conditional_source import (
        ConditionalSourceTransformer,
    )

    class Lookalike:
        kind = "dq"

        def possible_steps(self):
            return ()

        def active_step(self):
            return None

        def before_run(self):
            return None

    assert _lifecycle(ConditionalTransformer, ConditionalSourceTransformer, Lookalike) == []


@pytest.mark.parametrize("text", [
    "class T:\n    def __init__(self):\n        self.kind = 'process'",  # B2
    "class T:\n    def __init__(self):\n        self.possible_steps = lambda: ()",
    "def f(t):\n    setattr(t, 'active_step', None)",
    "def f(t):\n    t.kind: str = 'source'",
])
def test_a_protocol_member_set_on_an_instance_is_reported(text):
    assert instance_protocol_member_problems([("m0.py", text)])


def test_a_protocol_member_on_a_class_is_clean():
    text = "class W:\n    kind = 'process'\nW2 = W\nW.kind = 'process'\nlocal = {'kind': 1}"
    assert instance_protocol_member_problems([("m0.py", text)]) == []

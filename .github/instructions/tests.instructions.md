# Test Instructions

## Async

All test functions must be `async def`, even when they don't use `await`.
This is required by `pytestmark = pytest.mark.asyncio(loop_scope="module")`.

## Mocking

Mock as little as possible, and discuss any mock with the developer before
writing it.

- A test that mocks too much tests the mocks, not the code: it passes while
  the real behaviour is broken.
- Mocks have side effects of their own. A `MagicMock` has every attribute,
  every call returns a new mock and every call is recorded, so real code that
  inspects or recurses into one can loop forever and exhaust the memory of
  the machine.
- Use real objects (real tasks, real params models, the real Redis broker and
  database the test suite provides) wherever they are available. Mock only
  what cannot run locally, such as the Kubernetes API, and only at that
  boundary.
- Never pass a bare `MagicMock` where the code expects a real model or a
  `TaskRun`.

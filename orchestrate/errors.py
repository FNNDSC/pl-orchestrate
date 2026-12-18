"""Typed errors.

The most important distinction in this plugin is *retryable or not*:

* ``TransientError``  - the same call may succeed if repeated (timeouts, connection
  resets, HTTP 5xx / 429).
* ``PermanentError``  - repeating cannot help (bad token, unknown pipeline, malformed CSV).

pl-dyanon retried every ``HTTPError`` (including 401/404) and swallowed most other
exceptions; here callers decide what to do based on the type alone.
"""


class OrchestrateError(Exception):
    """Base class for all errors raised on purpose by this package."""


class TransientError(OrchestrateError):
    """Retrying the same operation may succeed."""


class PermanentError(OrchestrateError):
    """Retrying the same operation will not help."""


class NotFoundError(PermanentError):
    """HTTP 404: the resource does not exist (e.g. a deleted workflow or node)."""

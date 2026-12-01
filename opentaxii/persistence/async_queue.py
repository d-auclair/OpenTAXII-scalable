"""Public async-queue errors shared by persistence and HTTP layers."""


class AsyncQueueFull(RuntimeError):
    """Raised when atomic admission would exceed a configured queue limit."""

    def __init__(self, scope: str, retry_after: int = 60):
        self.scope = scope
        self.retry_after = retry_after
        super().__init__(f"The {scope} asynchronous mutation queue is full")


class AsyncQueueLeaseLost(RuntimeError):
    """Raised when a worker no longer owns the task it was processing."""


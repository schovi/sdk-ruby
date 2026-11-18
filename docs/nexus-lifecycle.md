# Nexus task lifecycle

Nexus start and cancel operation contexts expose `task_cancellation`, a `Temporalio::Cancellation` object.
Handlers can call `wait`, `canceled?`, or `check!` on this object.
Core cancellation identifies the task by its opaque task token.
Cancellation callbacks run outside the worker's task registry mutex.

The worker registers tasks before submitting them to the thread pool.
Shutdown waits for registered handlers and their completion submissions before finalizing the bridge.
Core supplies shutdown cancellation through the existing Nexus polling path.
Cancellation is cooperative. A handler that ignores cancellation can delay shutdown.
The worker releases task registrations even when completion submission fails.

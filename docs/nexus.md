Register NexusRPC::ServiceHandler instances with `Worker.new(client:, task_queue:, nexus_services: [service])`.
The worker enables Nexus polling only when services exist. It uses the client data converter and operation input/output hints.
Handlers receive StartOperationContext and decoded input. They may return a value or StartOperationResultSync.
StartOperationResultAsync returns an accepted token. Cancel requests call the operation handler's cancel method.
HandlerError produces a Nexus handler error. OperationError produces an unsuccessful operation. Unexpected exceptions produce internal errors.
Handlers run on the shared thread pool. Core task cancellation reaches the context's cooperative cancellation object.
Shutdown waits for active handlers and completion submissions. Handlers that ignore cancellation can delay shutdown.
Reference: https://github.com/temporalio/sdk-python/blob/main/temporalio/worker/_nexus.py

WorkflowRunOperationHandler accepts client:, workflow:, and task_queue:.
It uses the Nexus request ID as the workflow ID and start request ID.
The completion callback includes Nexus-Operation-Token with a base64url JSON token containing t=1, ns, and wid.
Cancellation targets the workflow ID, including continued runs. Missing workflows count as canceled.
Python references: https://github.com/temporalio/sdk-python/tree/main/temporalio/nexus

# typed: true

class Temporalio::Internal::Worker::NexusWorker
  extend T::Sig

  sig { params(worker: Temporalio::Worker).void }
  def initialize(worker); end

  sig { params(bytes: String).void }
  def handle_task(bytes); end

  sig { params(token: String).void }
  def finish_task(token); end

  sig { void }
  def wait_all_complete; end

  sig { params(task: Temporalio::Internal::Bridge::Api::Nexus::NexusTask, cancellation: Temporalio::Cancellation).void }
  def execute_task(task, cancellation); end

  sig { params(request: Temporalio::Api::Nexus::V1::Request, cancellation: Temporalio::Cancellation, request_deadline: T.nilable(Time), endpoint: String).returns(Temporalio::Api::Nexus::V1::Response) }
  def dispatch(request, cancellation = Temporalio::Cancellation.new, request_deadline: nil, endpoint: ''); end
end

class Temporalio::Internal::Worker::NexusWorker::HandlerInbound
  extend T::Sig

  sig { params(handler: NexusRPC::OperationHandler).void }
  def initialize(handler); end

  sig { params(input: Temporalio::Worker::Interceptor::Nexus::StartOperationInput).returns(T.any(NexusRPC::StartOperationResultSync, NexusRPC::StartOperationResultAsync)) }
  def start_operation(input); end

  sig { params(input: Temporalio::Worker::Interceptor::Nexus::CancelOperationInput).void }
  def cancel_operation(input); end
end

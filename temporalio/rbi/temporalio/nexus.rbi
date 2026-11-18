# typed: true

class Temporalio::Nexus::WorkflowRunOperationHandler
  extend T::Sig

  sig { params(client: Temporalio::Client, workflow: T.any(T.class_of(Temporalio::Workflow::Definition), String), task_queue: String).void }
  def initialize(client:, workflow:, task_queue:); end

  sig { params(context: NexusRPC::StartOperationContext, input: Object).returns(NexusRPC::StartOperationResultAsync) }
  def start(context, input); end

  sig { params(_context: NexusRPC::CancelOperationContext, token: String).returns(NilClass) }
  def cancel(_context, token); end
end

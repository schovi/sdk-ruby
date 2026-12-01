# typed: true

module Temporalio::Nexus::Context
  extend T::Sig

  sig { returns(T.any(Temporalio::Nexus::StartOperationContext, Temporalio::Nexus::CancelOperationContext)) }
  def self.current; end

  sig { returns(String) }
  attr_reader :endpoint

  sig { returns(Temporalio::Client) }
  def client; end

  sig { returns(String) }
  def namespace; end

  sig { returns(String) }
  def task_queue; end

  sig { returns(Logger) }
  def logger; end

  sig { returns(Temporalio::Metric::Meter) }
  def metric_meter; end
end

class Temporalio::Nexus::StartOperationContext < NexusRPC::StartOperationContext
  include Temporalio::Nexus::Context
  extend T::Sig

  sig do
    params(workflow: T.any(T.class_of(Temporalio::Workflow::Definition), String, Symbol), args: T.nilable(Object),
           id: String, task_queue: String, options: T.nilable(Object)).returns(Temporalio::Client::WorkflowHandle)
  end
  def start_workflow(workflow, *args, id:, task_queue: self.task_queue, **options); end
end

class Temporalio::Nexus::CancelOperationContext < NexusRPC::CancelOperationContext
  include Temporalio::Nexus::Context
end

class Temporalio::Nexus::WorkflowRunOperationHandler
  extend T::Sig

  sig { params(block: T.proc.params(context: NexusRPC::StartOperationContext, input: T.nilable(Object)).returns(Temporalio::Client::WorkflowHandle)).void }
  def initialize(&block); end

  sig { params(context: NexusRPC::StartOperationContext, input: T.nilable(Object)).returns(NexusRPC::StartOperationResultAsync) }
  def start(context, input); end

  sig { params(context: NexusRPC::CancelOperationContext, token: String).returns(NilClass) }
  def cancel(context, token); end
end

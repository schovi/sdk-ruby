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

  sig { params(bytes: String, cancellation: Temporalio::Cancellation).void }
  def execute_task(bytes, cancellation = Temporalio::Cancellation.new); end

  sig { params(request: Temporalio::Api::Nexus::V1::Request, cancellation: Temporalio::Cancellation).returns(Temporalio::Api::Nexus::V1::Response) }
  def dispatch(request, cancellation = Temporalio::Cancellation.new); end
end

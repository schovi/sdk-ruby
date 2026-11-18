# typed: true

class Temporalio::Internal::Worker::NexusWorker
  extend T::Sig

  sig { params(worker: Temporalio::Worker).void }
  def initialize(worker); end

  sig { params(bytes: String).void }
  def handle_task(bytes); end

  sig { params(bytes: String).void }
  def execute_task(bytes); end

  sig { params(request: Temporalio::Api::Nexus::V1::Request).returns(Temporalio::Api::Nexus::V1::Response) }
  def dispatch(request); end
end

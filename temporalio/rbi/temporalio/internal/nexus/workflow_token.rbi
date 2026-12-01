# typed: true

module Temporalio::Internal::Nexus::WorkflowToken
  extend T::Sig

  sig { params(link: NexusRPC::Link).returns(Temporalio::Api::Common::V1::Link) }
  def self.link_to_proto(link); end

  sig { params(namespace: String, workflow_id: String).returns(String) }
  def self.encode(namespace:, workflow_id:); end

  sig { params(token: String).returns(T::Hash[String, T.any(Integer, String, NilClass)]) }
  def self.decode(token); end
end

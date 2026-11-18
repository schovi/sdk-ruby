# typed: true

module Temporalio::Internal::Nexus::WorkflowToken
  extend T::Sig

  sig { params(namespace: String, workflow_id: String).returns(String) }
  def self.encode(namespace:, workflow_id:); end

  sig { params(token: String).returns(T::Hash[String, T.any(Integer, String, NilClass)]) }
  def self.decode(token); end
end

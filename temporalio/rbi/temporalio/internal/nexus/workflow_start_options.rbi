# typed: true

module Temporalio::Internal::Nexus::WorkflowStartOptions
  extend T::Sig

  sig do
    returns(T.nilable(T::Hash[Symbol, T.any(String, T::Array[Temporalio::Api::Common::V1::Callback], T::Array[Temporalio::Api::Common::V1::Link])]))
  end
  def self.current; end

  sig do
    returns(T.nilable(T::Hash[Symbol, T.any(String, T::Array[Temporalio::Api::Common::V1::Callback], T::Array[Temporalio::Api::Common::V1::Link])]))
  end
  def self.take; end

  sig do
    params(callbacks: T::Array[Temporalio::Api::Common::V1::Callback], namespace: String, workflow_id: String)
      .returns(T::Array[Temporalio::Api::Common::V1::Callback])
  end
  def self.completion_callbacks(callbacks, namespace:, workflow_id:); end

  sig do
    params(options: T::Hash[Symbol, T.any(String, T::Array[Temporalio::Api::Common::V1::Callback], T::Array[Temporalio::Api::Common::V1::Link])])
      .returns(T.nilable(Object))
  end
  def self.with(options); end
end

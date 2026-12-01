# frozen_string_literal: true

require 'temporalio/internal/nexus/workflow_token'

module Temporalio
  module Internal
    module Nexus
      module WorkflowStartOptions
        def self.current
          Thread.current[:temporalio_nexus_workflow_start_options]
        end

        def self.take
          options = current
          Thread.current[:temporalio_nexus_workflow_start_options] = nil
          options
        end

        def self.completion_callbacks(callbacks, namespace:, workflow_id:)
          callbacks.map do |callback|
            next callback unless callback.nexus && callback.nexus.header['Nexus-Operation-Token']

            copy = callback.dup
            copy.nexus = Api::Common::V1::Callback::Nexus.new(
              url: callback.nexus.url,
              header: callback.nexus.header.to_h.merge(
                'Nexus-Operation-Token' => WorkflowToken.encode(namespace: namespace, workflow_id: workflow_id)
              )
            )
            copy
          end
        end

        def self.with(options)
          previous = current
          Thread.current[:temporalio_nexus_workflow_start_options] = options
          yield
        ensure
          Thread.current[:temporalio_nexus_workflow_start_options] = previous
        end
      end
    end
  end
end

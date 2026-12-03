# nexus-rpc

> **Experimental.** This is a first Ruby implementation of the [Nexus RPC](https://github.com/nexus-rpc/api) SDK, built alongside Nexus handler support for [temporalio/sdk-ruby](https://github.com/temporalio/sdk-ruby) ([#232](https://github.com/temporalio/sdk-ruby/issues/232)). It is intended to be transferred to the [nexus-rpc](https://github.com/nexus-rpc) GitHub organization next to the other Nexus SDKs.
>
> It is not published to RubyGems yet. Use it via git:
>
> ```ruby
> gem 'nexus-rpc', git: 'https://github.com/schovi/nexus-sdk-ruby', ref: '<commit>'
> ```

Pure Ruby Nexus service definitions and handler contracts. Requires Ruby 3.2 or later.

```ruby
require 'nexus_rpc'

operation = NexusRPC::OperationDefinition.new(name: 'echo', input_type: String, output_type: String)
service = NexusRPC::ServiceDefinition.new(name: 'Echo', operations: [operation])
handler = NexusRPC::ServiceHandler.new(
  definition: service,
  handlers: {'echo' => NexusRPC::SyncOperationHandler.new { |context, input| input }}
)
context = NexusRPC::StartOperationContext.new(service: 'Echo', operation: 'echo', request_id: 'unique-request')
handler.operation_handler('echo').start(context, 'hello').value # => "hello"
```

Subclass `OperationHandler` for asynchronous operations. Implement `start(context, input)` and `cancel(context, token)`.
Return `StartOperationResultSync.new(value)` for completion, or `StartOperationResultAsync.new(token)` for acceptance.
Tokens are opaque nonempty strings. The application owns their format and persistence.
Cancellation must be idempotent. A successful cancel response acknowledges the request, not completion.
Use `request_id` to deduplicate starts. Deliver asynchronous completion through `callback_url` with `callback_headers`.
The application or hosting SDK owns callback delivery, persistence, serialization, and transport.

Raise `OperationError` with state `:failed` or `:canceled` for completed operations.
Raise `HandlerError` for request failures. Its type and retry behavior remain available to the hosting SDK.
Use known symbols for local errors, including `:request_timeout` and `:conflict`.
Use a nonempty string for an unknown wire error type received from another implementation.
The host preserves that string without converting it to a Ruby symbol.
Ruby exception causes use normal `raise ..., cause: error` semantics.

Contexts expose headers, request deadlines, and a host-supplied `task_cancellation` object.
Deadlines use `Time`. Request cancellation is distinct from operation cancellation.
The cancellation object provides `canceled?`, `canceled_reason`, `check!`, `wait`, `add_cancel_callback`, and `remove_cancel_callback`.
The RBS `_Cancellation` interface accepts host implementations without a Temporal dependency.
Start contexts expose inbound links and a mutable outbound link list. `Link` requires an absolute URL and a type.
Invalid URLs raise `ArgumentError`. Hosts should log and skip invalid inbound links.
Input and output types are metadata. This gem does not validate or serialize application payloads.

The API follows the official [Python handler contracts](https://github.com/nexus-rpc/sdk-python/tree/main/src/nexusrpc/handler)
and [TypeScript handler contracts](https://github.com/nexus-rpc/sdk-typescript/tree/main/src/handler).
This gem has no Temporal or native bridge dependency.

Run checks: `bundle install`, then `bundle exec rake`.
Validate signatures: `bundle exec rbs -I sig validate`. Build: `gem build nexus-rpc.gemspec`.

This repository remains unpublished. David Schovanec (`david@schovi.cz`) holds the current copyright.
Ownership and a hosted source location remain undecided. The homepage points to the Nexus specification.
Source and changelog metadata URLs await that decision.

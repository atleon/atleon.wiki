### Avoid Implementing `Subscriber`
It is not intended for users to have to implement `Subscriber`, either manually or by extending `reactor.core.publisher.BaseSubscriber`. If you find yourself going down this route, it is better to refactor the actions you're taking on the data being subscribed to with usages of `AloFlux` operators, like `map` and/or `consume`.

### Guard Against Transient Failures with `AloFlux::resubscribeOnError`
Interacting with I/O resources (like message brokers, databases, or network-attached services) always incurs the possibility of transient failures. A good way to handle resiliency against such errors is with time-delayed retries. It is therefore recommended to consistently use `resubscribeOnError` towards the end of any `AloFlux` pipeline.
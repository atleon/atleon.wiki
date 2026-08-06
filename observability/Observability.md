Atleon provides observability decorations on `Alo` element contexts, including metrics and distributed tracing. In being targeted at operations on `Alo` elements, these decorations are most applicable when using "high-level" clients.

### Alo Decoration
The main way Atleon provides observability into message processing pipelines is through [Alo decoration](Alo,-AloFlux,-and-AloDecorator#alodecorator). While you can explicitly configure observability decoration through `ConfigSource`, it is also possible to activate automatic observability decoration through "auto-decoration" and including various `-auto` dependencies in your project.

For example, to have your message processing automatically instrumented with metrics through [Micrometer](https://micrometer.io/), just include the following dependency:

```xml
<dependencies>
    <dependency>
        <groupId>io.atleon</groupId>
        <artifactId>atleon-micrometer-auto</artifactId>
        <version>${atleon.version}</version>
        <scope>runtime</scope>
    </dependency>
</dependencies>
```

### Supported Observation
Atleon provides out-of-the-box integrations with certain popular observability libraries:

| Library                        | Metrics | Tracing |
|--------------------------------|:-------:|:-------------------:|
| [Micrometer](Micrometer)       |    ✅   |          ⚠️          |
| [Opentracing](Opentracing)     |    ❌   |          ✅          |
| [Opentelemetry](Opentelemetry) |    ❌   |          ✅          |
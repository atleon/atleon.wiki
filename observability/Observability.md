The ability to observe message processing through metrics and tracing is a first class concern in Atleon.

Observability is implemented through [Alo decoration](Alo,-AloFlux,-and-AloDecorator#alodecorator). While you can explicitly configure observability decoration through `ConfigSource`, it is also possible to activate automatic observability decoration through "auto-decoration" and including various `-auto` dependencies in your project.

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
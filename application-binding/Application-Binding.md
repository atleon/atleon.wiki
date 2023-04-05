After creating your `AloStreamConfig` and `AloStream`, the last thing to do is to bind them and wire into your application's lifecycle.

### Supported Application Frameworks and Features
The following frameworks and associated functionalities are supported by Atleon out-of-the-box

| Framework        | Stream Lifecycle | REST management |
|------------------|:----------------:|:---------------:|
| [Spring](Spring) |        ✅         |        ✅        |

* **Stream Lifecycle**: Registered streams are started with the application and stopped when the application shuts down
* **REST management**: Atleon resources (i.e. streams) are manageable (start, stop, current state) through REST API
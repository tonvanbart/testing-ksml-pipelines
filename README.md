## Testing KSML pipelines using the test utilities

This is a quick example of how to test [KSML](https://axual.github.io/ksml/) definitions using the KSML test utilities.
<br>
The test utilities are provided as a separate Maven artifact and need to be added in the project pom as follows:

```xml
        <dependency>
            <groupId>io.axual.ksml</groupId>
            <artifactId>ksml</artifactId>
            <classifier>tests</classifier>
            <type>test-jar</type>
            <version>${ksml.version}</version>
            <scope>test</scope>
        </dependency>
```

Next to this you need to add ksml itself and some other libraries. This example provides a sample
pipeline definitions in `pipelines/` and illustrates the use of AVRO with schema's stored
in `pipelines/schemas`. The pipeline does some filtering, and the single Java test class 
verifies that the filtering happens as intended.

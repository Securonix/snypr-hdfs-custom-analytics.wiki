To enable logging for your custom Spark job, you must provide the tag below in log4j2.xml (sparkJobs/conf folder on YARN gateway server)

```
<!-- Job #Custom --> 
        <!-- Enable Logging for Custom Analyzer Job -->
        <Logger name="com.securonix.customanalyzer" level="debug" additivity="false">
            <AppenderRef ref="Console"/>
        </Logger>
```
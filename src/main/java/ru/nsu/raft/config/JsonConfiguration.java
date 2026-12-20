package ru.nsu.raft.config;

import org.springframework.boot.jackson.autoconfigure.JsonFactoryBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.core.StreamReadConstraints;
import tools.jackson.core.StreamWriteConstraints;
import tools.jackson.core.json.JsonFactory;
import tools.jackson.core.json.JsonFactoryBuilder;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

@Configuration(proxyBeanMethods = false)
public class JsonConfiguration {
    // Jackson accepts -1 for document/token limits, but requires int bounds for individual tokens.
    private static void configure(JsonFactoryBuilder builder) {
        builder.streamReadConstraints(StreamReadConstraints.builder()
            .maxDocumentLength(-1)
            .maxTokenCount(-1)
            .maxStringLength(Integer.MAX_VALUE)
            .maxNameLength(Integer.MAX_VALUE)
            .maxNumberLength(Integer.MAX_VALUE)
            .maxNestingDepth(Integer.MAX_VALUE)
            .build());
        builder.streamWriteConstraints(StreamWriteConstraints.builder()
            .maxNestingDepth(Integer.MAX_VALUE)
            .build());
    }

    @Bean
    JsonFactoryBuilderCustomizer httpJsonConstraints() {
        return JsonConfiguration::configure;
    }

    public static final JsonMapper VALUES = valueMapper();

    private static JsonMapper valueMapper() {
        var builder = JsonFactory.builder();
        configure(builder);
        return JsonMapper.builder(builder.build())
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS, DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();
    }
}

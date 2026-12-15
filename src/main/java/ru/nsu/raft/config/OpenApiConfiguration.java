package ru.nsu.raft.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class OpenApiConfiguration {
    @Bean
    OpenAPI raftOpenApi() {
        return new OpenAPI().info(new Info()
            .title("Raft API")
            .version("0.1.0")
            .description("Выборы лидера и репликация лога в учебном кластере Raft."));
    }

    @Bean
    org.springdoc.core.customizers.OpenApiCustomizer clientContract() throws java.io.IOException {
        var mapper = io.swagger.v3.core.util.Json31.mapper();
        try (var stream = getClass().getResourceAsStream("/openapi_lock.json")) {
            OpenAPI contract = mapper.readValue(stream, OpenAPI.class);
            return api -> {
                contract.getPaths().forEach(api::path);
                contract.getComponents().getSchemas().forEach(api::schema);
                api.getInfo().description(contract.getInfo().getDescription());
            };
        }
    }
}

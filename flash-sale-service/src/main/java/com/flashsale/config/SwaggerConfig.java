package com.flashsale.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class SwaggerConfig {

    @Bean
    public OpenAPI openAPI() {
        return new OpenAPI()
                .info(new Info()
                        .title("Flash Sale Platform API")
                        .description("Flash Sale & Payment Processing Platform — flash-sale-service")
                        .version("1.0.0"));
    }
}

package org.nfcu.kafkaexplorer.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.ResourceHandlerRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration
public class WebResourceConfig implements WebMvcConfigurer {

    @Override
    public void addResourceHandlers(ResourceHandlerRegistry registry) {
        registry.addResourceHandler("/kafka-topic-browser/css/**")
                .addResourceLocations("classpath:/static/css/");

        registry.addResourceHandler("/kafka-topic-browser/js/**")
                .addResourceLocations("classpath:/static/js/");
    }
}

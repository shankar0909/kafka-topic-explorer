package org.nfcu.kafkaexplorer.controller;

import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;

@Controller
public class UiController {

    @GetMapping({"/", "/kafka-topic-browser", "/kafka-topic-browser/"})
    public String index(Model model) {
        model.addAttribute("title", "Kafka Message Explorer");
        return "index";
    }
}

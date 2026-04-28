package com.example.aikafka.observability.autoconfigure;

import org.springframework.boot.context.properties.ConfigurationProperties;
import java.util.Map;
import java.util.HashMap;

@ConfigurationProperties(prefix = "spring.ai-kafka.observability")
public class AiKafkaObservabilityProperties {

    private boolean enabled = true;
    private boolean logPrompts = false;
    private boolean logCompletions = false;
    private Cost cost = new Cost();

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean v) { this.enabled = v; }
    public boolean isLogPrompts() { return logPrompts; }
    public void setLogPrompts(boolean v) { this.logPrompts = v; }
    public boolean isLogCompletions() { return logCompletions; }
    public void setLogCompletions(boolean v) { this.logCompletions = v; }
    public Cost getCost() { return cost; }
    public void setCost(Cost v) { this.cost = v; }

    public static class Cost {
        private boolean enabled = true;
        private Map<String, ModelPrice> prices = new HashMap<>();

        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean v) { this.enabled = v; }
        public Map<String, ModelPrice> getPrices() { return prices; }
        public void setPrices(Map<String, ModelPrice> v) { this.prices = v; }

        public static class ModelPrice {
            private double input;  // per 1K tokens
            private double output; // per 1K tokens

            public double getInput() { return input; }
            public void setInput(double v) { this.input = v; }
            public double getOutput() { return output; }
            public void setOutput(double v) { this.output = v; }
        }
    }
}

# Prompt Template Format

## How Prompts Work

The starter loads prompt templates from `src/main/resources/prompts/` on the classpath.
When you call `.process(ai -> ai.chat("my-prompt"))`, the starter resolves `prompts/my-prompt.st`
and reads it as a UTF-8 string.

Resolution is done by `AiKafkaAutoConfiguration` using Spring's `ResourceLoader`:

```java
resourceLoader.getResource("classpath:prompts/" + promptName + ".st")
```

If the file is not found, the pipeline throws `IllegalArgumentException: Prompt not found: <name>`.

## File Format

| Property  | Value                              |
|-----------|------------------------------------|
| Extension | `.st`                              |
| Location  | `src/main/resources/prompts/`      |
| Encoding  | UTF-8                              |
| Variables | `{variableName}` placeholder syntax |

## Variable Substitution

The only variable substitution performed by the starter is:

```
{input}  →  input.toString()
```

The entire input object is serialized to a string via `toString()` and replaces every `{input}`
occurrence in the template before the message is sent to the LLM.

**Implication:** if your pipeline input is a structured object (e.g. a record or POJO),
override `toString()` to produce a readable representation, or use a flat string as the
pipeline input and reference specific fields with named placeholders inside the prompt itself
(as the demo does with `{ticketId}`, `{category}`, etc. — those are not substituted by the
starter; they are part of the literal prompt text passed to the LLM).

## Writing Effective Prompts

### Always request structured output

When using `.process(ai -> ai.chat("prompt", OutputType.class))`, the ChatClient calls
`spec.entity(OutputType.class)`, which relies on Spring AI's structured output converters.
The prompt **must** instruct the LLM to return valid JSON that matches your output type,
otherwise deserialization will fail.

Key rules:
- Declare exactly which JSON fields are expected.
- Include a concrete example response.
- End with `Return ONLY valid JSON` to suppress markdown code fences.

### Example: Classification Prompt

File: `spring-ai-kafka-demo/src/main/resources/prompts/classify-ticket.st`

```
You are a customer support ticket classifier. Analyze the ticket and return a JSON response.

Ticket:
Subject: {subject}
Body: {body}

Classify into:
- category: one of BILLING, TECHNICAL, ACCOUNT, GENERAL
- sentiment: one of POSITIVE, NEUTRAL, FRUSTRATED, ANGRY
- summary: one-sentence summary of the customer's issue

Return ONLY valid JSON with fields: ticketId, category, sentiment, summary
Example: {"ticketId": "123", "category": "BILLING", "sentiment": "FRUSTRATED", "summary": "Customer wants refund for double charge"}
```

Note: `{subject}`, `{body}` are literal text in the prompt — they are not substituted by the
starter. The pipeline input (`{input}`) would contain the full ticket text when `toString()` is
called on it.

### Example: Routing Prompt

File: `spring-ai-kafka-demo/src/main/resources/prompts/route-ticket.st`

```
You are a customer support router. Based on the classified ticket, determine the priority.

Ticket ID: {ticketId}
Category: {category}
Sentiment: {sentiment}
Summary: {summary}

Rules:
- URGENT: sentiment is ANGRY, or category is BILLING with FRUSTRATED sentiment
- AUTO_RESOLVE: category is ACCOUNT with NEUTRAL or POSITIVE sentiment (password resets, simple questions)
- NORMAL: everything else

Return ONLY valid JSON with fields: ticketId, priority, routingReason
Example: {"ticketId": "123", "priority": "URGENT", "routingReason": "Angry customer with billing issue requires immediate attention"}
```

## Tips

- Keep prompts focused on a single task — one prompt, one responsibility.
- Always specify the exact JSON fields the LLM must return and their allowed values.
- Include a concrete example response at the end of the prompt.
- Use `Return ONLY valid JSON` as the final instruction to prevent the LLM from wrapping output
  in markdown code fences (` ```json ... ``` `), which breaks deserialization.
- For multi-step pipelines (like the demo), chain prompts: the output topic of step 1 feeds the
  input topic of step 2, so each prompt only needs to handle one transformation.

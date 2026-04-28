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

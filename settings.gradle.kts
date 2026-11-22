rootProject.name = "event-driven-msa-lab"

include(
    "event-contracts",
    "order-service",
    "payment-service",
    "websocket-service",
    "inventory-service",
    "lock-lab",
    "incident-mcp",
)

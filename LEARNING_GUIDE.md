# Order Management System - Complete Learning Guide

## Table of Contents
1. [Project Overview](#project-overview)
2. [Technology Stack](#technology-stack)
3. [Architecture](#architecture)
4. [Design Patterns](#design-patterns)
5. [Domain-Driven Design (DDD)](#domain-driven-design-ddd)
6. [Spring Boot Fundamentals](#spring-boot-fundamentals)
7. [Annotations Deep Dive](#annotations-deep-dive)
8. [Database & JPA](#database--jpa)
9. [Messaging with Kafka](#messaging-with-kafka)
10. [Caching with Redis](#caching-with-redis)
11. [API Design](#api-design)
12. [Testing Strategy](#testing-strategy)
13. [Observability](#observability)
14. [Docker & Containerization](#docker--containerization)
15. [Interview Questions](#interview-questions)

---

## Project Overview

### What is this project?
This is an **Order Management System** built with **Spring Boot 3.3.5** following **Hexagonal Architecture** (Ports & Adapters) and **Domain-Driven Design (DDD)** principles. It demonstrates enterprise-level patterns for building scalable, maintainable microservices.

### What does it do?
- Creates, retrieves, confirms, and cancels orders
- Manages order lifecycle with state machine pattern
- Publishes domain events to Kafka for event-driven communication
- Implements Saga pattern for distributed transactions
- Caches data with Redis for performance
- Provides REST API with OpenAPI documentation

### Project Structure
```
src/main/java/com/erincak/orderproject/
├── api/                    # API Layer (Presentation)
│   ├── controller/         # REST Controllers
│   └── exception/          # Exception Handlers
├── application/            # Application Layer (Use Cases)
│   ├── dto/               # Data Transfer Objects
│   ├── mapper/            # Object Mappers (MapStruct)
│   ├── saga/              # Saga Orchestration
│   ├── service/           # Application Services
│   └── usecase/           # Use Case implementations
├── domain/                # Domain Layer (Business Logic)
│   ├── model/             # Entities, Value Objects, Events
│   ├── repository/        # Repository Interfaces (Ports)
│   └── service/           # Domain Services
├── infrastructure/        # Infrastructure Layer
│   ├── cache/             # Redis Cache Implementation
│   └── messaging/         # Kafka Producers/Consumers
└── config/                # Configuration Classes
```

---

## Technology Stack

### Core Technologies

| Technology | Version | Purpose |
|------------|---------|---------|
| Java | 21 | Programming Language (LTS) |
| Spring Boot | 3.3.5 | Application Framework |
| Spring Data JPA | 3.3.x | Database Access |
| PostgreSQL | Latest | Primary Database |
| Apache Kafka | Latest | Message Broker |
| Redis | Latest | Caching Layer |
| Flyway | 10.x | Database Migrations |
| MapStruct | 1.5.5 | Object Mapping |
| Lombok | 1.18.x | Boilerplate Reduction |

### Why These Technologies?

#### Java 21 (LTS)
- **Virtual Threads (Project Loom)**: Lightweight threads for high concurrency
- **Pattern Matching**: Cleaner switch expressions
- **Record Patterns**: Destructuring in pattern matching
- **Sealed Classes**: Restricted class hierarchies

#### Spring Boot 3.3.5
- **Auto-configuration**: Reduces boilerplate configuration
- **Embedded Server**: No external server deployment needed
- **Production-ready features**: Health checks, metrics, externalized config
- **Native compilation support**: GraalVM native images

#### PostgreSQL
- **ACID compliance**: Strong data consistency
- **JSON support**: Flexible schema when needed
- **Advanced indexing**: B-tree, GiST, GIN indexes
- **Partitioning**: Table partitioning for large datasets

#### Apache Kafka
- **High throughput**: Millions of messages per second
- **Durability**: Persistent message storage
- **Scalability**: Horizontal scaling with partitions
- **Exactly-once semantics**: Reliable message delivery

#### Redis
- **In-memory speed**: Sub-millisecond latency
- **Data structures**: Strings, hashes, lists, sets, sorted sets
- **Pub/Sub**: Real-time messaging
- **TTL support**: Automatic cache expiration

---

## Architecture

### Hexagonal Architecture (Ports & Adapters)

```
                    ┌─────────────────────────────────────────┐
                    │              API Layer                   │
                    │         (REST Controllers)               │
                    └─────────────────┬───────────────────────┘
                                      │
                    ┌─────────────────▼───────────────────────┐
                    │          Application Layer               │
                    │    (Use Cases, DTOs, Mappers, Saga)     │
                    └─────────────────┬───────────────────────┘
                                      │
                    ┌─────────────────▼───────────────────────┐
                    │           Domain Layer                   │
                    │  (Entities, Value Objects, Events,       │
                    │   Repository Interfaces, Domain Services)│
                    └─────────────────┬───────────────────────┘
                                      │
                    ┌─────────────────▼───────────────────────┐
                    │        Infrastructure Layer              │
                    │  (JPA Repositories, Kafka, Redis, etc.) │
                    └─────────────────────────────────────────┘
```

### Layer Responsibilities

#### 1. API Layer (`api/`)
**Purpose**: Handle HTTP requests and responses

```java
@RestController
@RequestMapping("/api/v1/orders")
public class OrderController {
    // Handles HTTP requests
    // Validates input
    // Returns HTTP responses
}
```

**Key Components**:
- `OrderController`: REST endpoint definitions
- `GlobalExceptionHandler`: Centralized error handling
- `OrderNotFoundException`: Custom exception

#### 2. Application Layer (`application/`)
**Purpose**: Orchestrate use cases, coordinate domain objects

```java
@Service
public class CreateOrderUseCase {
    private final OrderService orderService;

    public OrderResponse execute(CreateOrderRequest request) {
        // Orchestrates the create order flow
        return orderService.createOrder(request);
    }
}
```

**Key Components**:
- `CreateOrderUseCase`: Creates new orders
- `GetOrderUseCase`: Retrieves orders
- `OrderServiceImpl`: Main service implementation
- `OrderMapper`: DTO to Entity mapping
- `OrderSaga`: Saga orchestration for distributed transactions

#### 3. Domain Layer (`domain/`)
**Purpose**: Contains business logic, entities, and domain events

```java
@Entity
public class Order extends BaseEntity {
    private UUID customerId;
    private OrderStatus status;
    private List<OrderItem> items;

    public static Order create(UUID customerId, List<OrderItem> items) {
        // Business logic for order creation
        // Generates domain events
    }
}
```

**Key Components**:
- `Order`: Aggregate root entity
- `OrderItem`: Value object (embedded)
- `OrderStatus`: Enum for order states
- `DomainEvent`: Base event interface
- `OrderCreatedEvent`, `OrderConfirmedEvent`, `OrderCancelledEvent`: Domain events

#### 4. Infrastructure Layer (`infrastructure/`)
**Purpose**: Implement technical concerns (database, messaging, caching)

```java
@Component
public class OrderEventProducer {
    private final KafkaTemplate<String, String> kafkaTemplate;

    public void publishEvent(DomainEvent event) {
        // Publishes events to Kafka
    }
}
```

**Key Components**:
- `OrderEventProducer`: Kafka message producer
- `OutboxProcessor`: Transactional outbox pattern
- `OrderCacheService`: Redis caching

### Dependency Rule
**CRITICAL**: Dependencies only point inward!

```
API → Application → Domain ← Infrastructure
```

- Domain layer has NO dependencies on other layers
- Application layer depends only on Domain
- Infrastructure implements Domain interfaces
- API depends on Application

---

## Design Patterns

### 1. Repository Pattern
**Purpose**: Abstract data access layer

```java
// Port (Interface in Domain layer)
@Repository
public interface OrderRepository extends JpaRepository<Order, UUID> {
    @Query("SELECT o FROM Order o LEFT JOIN FETCH o.items WHERE o.id = :id")
    Optional<Order> findByIdWithItems(@Param("id") UUID id);

    Page<Order> findByCustomerId(UUID customerId, Pageable pageable);
}
```

**Benefits**:
- Decouples business logic from data access
- Enables easy testing with mocks
- Allows switching database implementations

### 2. Factory Pattern
**Purpose**: Encapsulate object creation logic

```java
public class Order extends BaseEntity {
    public static Order create(UUID customerId, List<OrderItem> items) {
        Order order = new Order();
        order.customerId = customerId;
        order.items = new ArrayList<>(items);
        order.status = OrderStatus.PENDING;
        order.calculateTotalAmount();

        // Register domain event
        order.registerEvent(new OrderCreatedEvent(order.getId(), customerId));

        return order;
    }
}
```

**Benefits**:
- Centralizes creation logic
- Ensures invariants are satisfied
- Enables domain event registration

### 3. State Machine Pattern
**Purpose**: Manage entity state transitions

```java
public enum OrderStatus {
    PENDING,
    CONFIRMED,
    SHIPPED,
    DELIVERED,
    CANCELLED;

    public boolean canTransitionTo(OrderStatus newStatus) {
        return switch (this) {
            case PENDING -> newStatus == CONFIRMED || newStatus == CANCELLED;
            case CONFIRMED -> newStatus == SHIPPED || newStatus == CANCELLED;
            case SHIPPED -> newStatus == DELIVERED;
            case DELIVERED, CANCELLED -> false;
        };
    }
}
```

**Benefits**:
- Enforces valid state transitions
- Documents allowed transitions
- Prevents invalid states

### 4. Domain Events Pattern
**Purpose**: Decouple domain actions from side effects

```java
public abstract class BaseEntity {
    @Transient
    private final List<DomainEvent> domainEvents = new ArrayList<>();

    protected void registerEvent(DomainEvent event) {
        domainEvents.add(event);
    }

    public List<DomainEvent> getUncommittedEvents() {
        return Collections.unmodifiableList(domainEvents);
    }

    public void clearEvents() {
        domainEvents.clear();
    }
}
```

**Event Example**:
```java
public record OrderCreatedEvent(
    UUID orderId,
    UUID customerId,
    Instant occurredAt
) implements DomainEvent {
    public OrderCreatedEvent(UUID orderId, UUID customerId) {
        this(orderId, customerId, Instant.now());
    }
}
```

**Benefits**:
- Decouples domain from infrastructure
- Enables event-driven architecture
- Supports eventual consistency

### 5. Saga Pattern
**Purpose**: Manage distributed transactions

```java
@Component
public class OrderSaga {

    @KafkaListener(topics = "inventory-reserved")
    public void handleInventoryReserved(ConsumerRecord<String, String> record) {
        // Inventory reserved → Proceed to payment
        PaymentRequest paymentRequest = new PaymentRequest(orderId, amount);
        sendMessage("payment-requests", paymentRequest);
    }

    @KafkaListener(topics = "payment-failed")
    public void handlePaymentFailed(ConsumerRecord<String, String> record) {
        // Payment failed → Compensate: Release inventory, cancel order
        sendMessage("inventory-release-requests", releaseRequest);
        orderService.cancelOrder(orderId, "Payment failed");
    }
}
```

**Saga Flow**:
```
Order Created → Reserve Inventory → Process Payment → Confirm Order
                     │                    │
                     │ (failed)           │ (failed)
                     ▼                    ▼
              Cancel Order          Release Inventory
                                    Cancel Order
```

**Benefits**:
- Maintains data consistency across services
- Provides compensation for failures
- Enables long-running transactions

### 6. Transactional Outbox Pattern
**Purpose**: Ensure reliable event publishing

```java
@Entity
@Table(name = "outbox_events")
public class OutboxEvent {
    @Id
    private UUID id;
    private String aggregateType;
    private UUID aggregateId;
    private String eventType;
    private String payload;
    private OutboxStatus status;
    private Instant createdAt;
}

@Scheduled(fixedRate = 5000)
@Transactional
public void processOutboxEvents() {
    List<OutboxEvent> pendingEvents = outboxRepository.findByStatus(PENDING);
    for (OutboxEvent event : pendingEvents) {
        try {
            kafkaTemplate.send(topic, event.getPayload());
            event.setStatus(PROCESSED);
        } catch (Exception e) {
            event.setStatus(FAILED);
        }
    }
}
```

**Benefits**:
- Guarantees at-least-once delivery
- Prevents lost events on failures
- Maintains transactional consistency

### 7. DTO Pattern (Data Transfer Object)
**Purpose**: Transfer data between layers

```java
public record CreateOrderRequest(
    @NotNull(message = "Customer ID is required")
    UUID customerId,

    @NotEmpty(message = "Order items cannot be empty")
    @Valid
    List<OrderItemDto> items
) {}

public record OrderResponse(
    UUID id,
    UUID customerId,
    OrderStatus status,
    List<OrderItemDto> items,
    BigDecimal totalAmount,
    Instant createdAt,
    Instant updatedAt
) {}
```

**Benefits**:
- Decouples API contract from domain model
- Enables versioning
- Controls exposed data

### 8. Mapper Pattern
**Purpose**: Convert between DTOs and Entities

```java
@Mapper(componentModel = "spring")
public interface OrderMapper {

    OrderResponse toOrderResponse(Order order);

    List<OrderItem> toOrderItems(List<OrderItemDto> dtos);

    @Mapping(target = "id", ignore = true)
    OrderItem toOrderItem(OrderItemDto dto);
}
```

**Benefits**:
- Eliminates boilerplate mapping code
- Compile-time type safety
- Easy to maintain

---

## Domain-Driven Design (DDD)

### Core Concepts Implemented

#### 1. Aggregate
**Definition**: A cluster of domain objects treated as a single unit

```java
@Entity
public class Order extends BaseEntity {  // Aggregate Root

    @ElementCollection
    @CollectionTable(name = "order_items")
    private List<OrderItem> items;  // Part of the aggregate

    // All modifications go through the aggregate root
    public void addItem(OrderItem item) {
        items.add(item);
        calculateTotalAmount();
    }
}
```

**Rules**:
- External objects can only reference the aggregate root
- Changes to the aggregate must go through the root
- Aggregate boundaries define transactional boundaries

#### 2. Entity
**Definition**: Objects with a distinct identity that persists over time

```java
@MappedSuperclass
public abstract class BaseEntity {
    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @CreationTimestamp
    private Instant createdAt;

    @UpdateTimestamp
    private Instant updatedAt;
}
```

**Characteristics**:
- Has a unique identifier
- Identity remains constant through lifecycle
- Compared by ID, not attributes

#### 3. Value Object
**Definition**: Objects defined by their attributes, not identity

```java
@Embeddable
public class OrderItem {
    private UUID productId;
    private int quantity;
    private BigDecimal unitPrice;

    // No setter methods - immutable
    // Equality based on all attributes
}
```

**Characteristics**:
- Immutable
- Compared by value
- No identity
- Can be freely shared

#### 4. Domain Event
**Definition**: Something that happened in the domain that domain experts care about

```java
public record OrderCreatedEvent(
    UUID orderId,
    UUID customerId,
    Instant occurredAt
) implements DomainEvent {

    @Override
    public Instant occurredAt() {
        return occurredAt;
    }
}
```

**Use Cases**:
- Notify other bounded contexts
- Trigger side effects
- Enable event sourcing
- Audit trail

#### 5. Repository
**Definition**: Abstraction for accessing aggregates

```java
public interface OrderRepository extends JpaRepository<Order, UUID> {
    // Only for aggregate roots
    // Returns complete aggregates
    Optional<Order> findByIdWithItems(UUID id);
}
```

#### 6. Domain Service
**Definition**: Stateless operations that don't belong to any entity

```java
@Service
public class DomainEventPublisher {
    public void publishEvents(List<DomainEvent> events, String aggregateType) {
        // Domain logic that doesn't belong to any entity
    }
}
```

### Ubiquitous Language
Terms used consistently throughout the code:
- **Order**: A customer's request to purchase products
- **OrderItem**: A single line item in an order
- **Confirm**: Validate and accept an order
- **Cancel**: Terminate an order with a reason
- **Pending**: Order created but not yet confirmed

---

## Spring Boot Fundamentals

### Auto-Configuration
Spring Boot automatically configures beans based on classpath dependencies.

```java
@SpringBootApplication  // Enables auto-configuration
public class OrderProjectApplication {
    public static void main(String[] args) {
        SpringApplication.run(OrderProjectApplication.class, args);
    }
}
```

**What happens**:
1. `@SpringBootApplication` combines:
   - `@Configuration`: Marks as configuration class
   - `@EnableAutoConfiguration`: Enables auto-config
   - `@ComponentScan`: Scans for components

2. Auto-configures:
   - DataSource (PostgreSQL driver on classpath)
   - JPA EntityManagerFactory
   - Kafka configuration
   - Redis connection

### Dependency Injection
Spring manages object creation and dependencies.

```java
@Service
@RequiredArgsConstructor  // Lombok generates constructor
public class OrderServiceImpl implements OrderService {

    // Spring injects these dependencies
    private final OrderRepository orderRepository;
    private final OrderMapper orderMapper;
    private final DomainEventPublisher domainEventPublisher;

    // No need for manual instantiation
}
```

**Injection Types**:
1. **Constructor Injection** (Recommended)
   ```java
   @RequiredArgsConstructor
   public class MyService {
       private final Dependency dep;
   }
   ```

2. **Field Injection** (Not recommended)
   ```java
   @Autowired
   private Dependency dep;
   ```

3. **Setter Injection**
   ```java
   @Autowired
   public void setDependency(Dependency dep) {
       this.dep = dep;
   }
   ```

### Application Properties
External configuration in `application.yml`:

```yaml
spring:
  application:
    name: order-service

  datasource:
    url: jdbc:postgresql://localhost:5432/orderdb
    username: ${DB_USERNAME:postgres}
    password: ${DB_PASSWORD:postgres}

  jpa:
    hibernate:
      ddl-auto: validate  # Never use update in production!
    show-sql: false

  kafka:
    bootstrap-servers: localhost:9092
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.apache.kafka.common.serialization.StringSerializer
```

**Property Sources Priority**:
1. Command line arguments
2. Environment variables
3. application-{profile}.yml
4. application.yml

### Profiles
Environment-specific configuration:

```yaml
# application-dev.yml
spring:
  jpa:
    show-sql: true

logging:
  level:
    com.erincak: DEBUG

# application-prod.yml
spring:
  jpa:
    show-sql: false

logging:
  level:
    root: WARN
```

**Activation**:
```bash
java -jar app.jar --spring.profiles.active=prod
```

---

## Annotations Deep Dive

### Spring Core Annotations

#### `@SpringBootApplication`
```java
@SpringBootApplication
public class OrderProjectApplication { }
```
- Combines `@Configuration`, `@EnableAutoConfiguration`, `@ComponentScan`
- Entry point for Spring Boot applications

#### `@Configuration`
```java
@Configuration
public class KafkaConfig {
    @Bean
    public KafkaTemplate<String, String> kafkaTemplate() {
        return new KafkaTemplate<>(producerFactory());
    }
}
```
- Indicates a class declares `@Bean` methods
- Processed by Spring container to generate bean definitions

#### `@Bean`
```java
@Bean
public ObjectMapper objectMapper() {
    return new ObjectMapper()
        .registerModule(new JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
}
```
- Declares a method that returns a Spring-managed bean
- Bean name defaults to method name

#### `@Component`, `@Service`, `@Repository`, `@Controller`
```java
@Service  // Business logic
public class OrderServiceImpl { }

@Repository  // Data access
public interface OrderRepository { }

@Controller / @RestController  // Web layer
public class OrderController { }

@Component  // Generic component
public class OrderEventProducer { }
```
- All are stereotype annotations for component scanning
- Semantic meaning helps organize code

### Web Annotations

#### `@RestController`
```java
@RestController
@RequestMapping("/api/v1/orders")
public class OrderController { }
```
- Combines `@Controller` + `@ResponseBody`
- Returns JSON/XML directly (no view resolution)

#### `@RequestMapping`, `@GetMapping`, `@PostMapping`
```java
@GetMapping("/{id}")
public ResponseEntity<OrderResponse> getOrder(@PathVariable UUID id) { }

@PostMapping
public ResponseEntity<OrderResponse> createOrder(@RequestBody CreateOrderRequest request) { }

@DeleteMapping("/{id}")
public ResponseEntity<Void> cancelOrder(@PathVariable UUID id) { }
```
- Maps HTTP requests to handler methods
- `@GetMapping` = `@RequestMapping(method = GET)`

#### `@PathVariable`, `@RequestBody`, `@RequestParam`
```java
@GetMapping("/{id}")
public Order getOrder(
    @PathVariable UUID id,                    // From URL path
    @RequestParam(defaultValue = "0") int page  // From query string
) { }

@PostMapping
public Order createOrder(
    @RequestBody @Valid CreateOrderRequest request  // From request body
) { }
```

#### `@Valid`
```java
@PostMapping
public ResponseEntity<OrderResponse> createOrder(
    @Valid @RequestBody CreateOrderRequest request
) { }
```
- Triggers Bean Validation on the annotated parameter
- Works with `@NotNull`, `@NotEmpty`, `@Size`, etc.

### JPA Annotations

#### `@Entity`
```java
@Entity
@Table(name = "orders")
public class Order { }
```
- Marks a class as a JPA entity
- Will be mapped to a database table

#### `@Id`, `@GeneratedValue`
```java
@Id
@GeneratedValue(strategy = GenerationType.UUID)
private UUID id;
```
- `@Id`: Primary key field
- `@GeneratedValue`: Auto-generation strategy (UUID, AUTO, IDENTITY, SEQUENCE)

#### `@Column`
```java
@Column(name = "customer_id", nullable = false)
private UUID customerId;

@Column(precision = 19, scale = 4)
private BigDecimal totalAmount;
```
- Customizes column mapping
- Name, nullable, length, precision, etc.

#### `@Enumerated`
```java
@Enumerated(EnumType.STRING)
@Column(nullable = false)
private OrderStatus status;
```
- Maps enum to database
- `STRING`: Stores enum name (recommended)
- `ORDINAL`: Stores enum index (fragile)

#### `@ElementCollection`, `@CollectionTable`
```java
@ElementCollection
@CollectionTable(
    name = "order_items",
    joinColumns = @JoinColumn(name = "order_id")
)
private List<OrderItem> items = new ArrayList<>();
```
- Maps collection of value objects
- Creates a separate table for the collection

#### `@Embeddable`, `@Embedded`
```java
@Embeddable
public class OrderItem {
    private UUID productId;
    private int quantity;
    private BigDecimal unitPrice;
}

// In Order entity
@ElementCollection
private List<OrderItem> items;
```
- `@Embeddable`: Class can be embedded in an entity
- `@Embedded`: Embeds the class in another entity

#### `@MappedSuperclass`
```java
@MappedSuperclass
public abstract class BaseEntity {
    @Id
    private UUID id;

    @CreationTimestamp
    private Instant createdAt;
}
```
- Superclass that isn't an entity itself
- Subclasses inherit mappings

#### `@Transient`
```java
@Transient
private List<DomainEvent> domainEvents = new ArrayList<>();
```
- Field is NOT persisted to database
- Useful for computed/temporary values

#### `@Query`
```java
@Query("SELECT o FROM Order o LEFT JOIN FETCH o.items WHERE o.id = :id")
Optional<Order> findByIdWithItems(@Param("id") UUID id);
```
- Custom JPQL or native SQL query
- `JOIN FETCH` prevents N+1 problem

### Validation Annotations

#### Bean Validation (jakarta.validation)
```java
public record CreateOrderRequest(
    @NotNull(message = "Customer ID is required")
    UUID customerId,

    @NotEmpty(message = "Order items cannot be empty")
    @Size(min = 1, max = 100)
    @Valid
    List<OrderItemDto> items
) {}

public record OrderItemDto(
    @NotNull UUID productId,

    @Min(value = 1, message = "Quantity must be at least 1")
    @Max(value = 1000)
    int quantity,

    @NotNull
    @DecimalMin(value = "0.01")
    @Digits(integer = 15, fraction = 4)
    BigDecimal unitPrice
) {}
```

**Common Validators**:
- `@NotNull`: Not null
- `@NotEmpty`: Not null and not empty (strings, collections)
- `@NotBlank`: Not null and has non-whitespace characters
- `@Size(min, max)`: Size constraints
- `@Min`, `@Max`: Numeric bounds
- `@Email`: Valid email format
- `@Pattern(regex)`: Matches regex
- `@Valid`: Cascades validation to nested objects

### Lombok Annotations

#### `@Data`
```java
@Data  // Generates getters, setters, equals, hashCode, toString
public class MyClass {
    private String field;
}
```

#### `@Getter`, `@Setter`
```java
@Getter @Setter
private String name;

@Getter  // Read-only field
private final UUID id;
```

#### `@NoArgsConstructor`, `@AllArgsConstructor`, `@RequiredArgsConstructor`
```java
@NoArgsConstructor       // Default constructor
@AllArgsConstructor      // Constructor with all fields
@RequiredArgsConstructor // Constructor with final fields only
public class Order { }
```

#### `@Builder`
```java
@Builder
public class Order {
    private UUID id;
    private String name;
}

// Usage
Order order = Order.builder()
    .id(UUID.randomUUID())
    .name("Test")
    .build();
```

#### `@Slf4j`
```java
@Slf4j
public class OrderService {
    public void process() {
        log.info("Processing order");
        log.debug("Debug info: {}", details);
        log.error("Error occurred", exception);
    }
}
```
- Generates `private static final Logger log`

### Transaction Annotations

#### `@Transactional`
```java
@Service
@Transactional  // All methods are transactional
public class OrderServiceImpl {

    @Transactional(readOnly = true)  // Optimized for reads
    public Optional<OrderResponse> getOrder(UUID id) { }

    @Transactional(
        propagation = Propagation.REQUIRED,
        isolation = Isolation.READ_COMMITTED,
        timeout = 30,
        rollbackFor = Exception.class
    )
    public OrderResponse createOrder(CreateOrderRequest request) { }
}
```

**Propagation Types**:
- `REQUIRED` (default): Join existing or create new
- `REQUIRES_NEW`: Always create new (suspends existing)
- `MANDATORY`: Must have existing transaction
- `SUPPORTS`: Use if exists, otherwise non-transactional
- `NOT_SUPPORTED`: Execute non-transactionally
- `NEVER`: Throw if transaction exists

### Kafka Annotations

#### `@KafkaListener`
```java
@KafkaListener(
    topics = "order-events",
    groupId = "order-service",
    containerFactory = "kafkaListenerContainerFactory"
)
public void handleOrderEvent(
    ConsumerRecord<String, String> record,
    Acknowledgment ack
) {
    // Process message
    ack.acknowledge();  // Manual acknowledgment
}
```

### Scheduling Annotations

#### `@EnableScheduling`, `@Scheduled`
```java
@Configuration
@EnableScheduling
public class SchedulingConfig { }

@Component
public class OutboxProcessor {
    @Scheduled(fixedRate = 5000)  // Every 5 seconds
    public void processOutbox() { }

    @Scheduled(cron = "0 0 * * * *")  // Every hour
    public void hourlyTask() { }
}
```

---

## Database & JPA

### Entity Relationships

#### One-to-Many with ElementCollection
```java
@Entity
public class Order {
    @ElementCollection
    @CollectionTable(
        name = "order_items",
        joinColumns = @JoinColumn(name = "order_id")
    )
    private List<OrderItem> items = new ArrayList<>();
}
```

#### One-to-Many with Entity
```java
@Entity
public class Order {
    @OneToMany(
        mappedBy = "order",
        cascade = CascadeType.ALL,
        orphanRemoval = true
    )
    private List<OrderItem> items;
}

@Entity
public class OrderItem {
    @ManyToOne(fetch = FetchType.LAZY)
    @JoinColumn(name = "order_id")
    private Order order;
}
```

### Fetching Strategies

#### Lazy vs Eager Loading
```java
// LAZY (default for @OneToMany, @ManyToMany)
@OneToMany(fetch = FetchType.LAZY)
private List<OrderItem> items;  // Loaded on demand

// EAGER (default for @ManyToOne, @OneToOne)
@ManyToOne(fetch = FetchType.EAGER)
private Customer customer;  // Always loaded

// Best practice: Use LAZY and fetch explicitly
@Query("SELECT o FROM Order o LEFT JOIN FETCH o.items WHERE o.id = :id")
Optional<Order> findByIdWithItems(@Param("id") UUID id);
```

### N+1 Problem and Solutions

**Problem**:
```java
List<Order> orders = orderRepository.findAll();  // 1 query
for (Order order : orders) {
    order.getItems().size();  // N queries (one per order)
}
```

**Solutions**:

1. **JOIN FETCH**
```java
@Query("SELECT o FROM Order o LEFT JOIN FETCH o.items")
List<Order> findAllWithItems();
```

2. **@EntityGraph**
```java
@EntityGraph(attributePaths = {"items"})
List<Order> findAll();
```

3. **@BatchSize**
```java
@OneToMany
@BatchSize(size = 20)
private List<OrderItem> items;
```

### Database Migrations with Flyway

**Migration Files** (in `resources/db/migration/`):

```sql
-- V1__create_orders_table.sql
CREATE TABLE orders (
    id UUID PRIMARY KEY,
    customer_id UUID NOT NULL,
    status VARCHAR(50) NOT NULL,
    total_amount DECIMAL(19, 4) NOT NULL,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
);

-- V2__create_outbox_table.sql
CREATE TABLE outbox_events (
    id UUID PRIMARY KEY,
    aggregate_type VARCHAR(100) NOT NULL,
    aggregate_id UUID NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    payload TEXT NOT NULL,
    status VARCHAR(50) NOT NULL,
    created_at TIMESTAMP NOT NULL
);
```

**Naming Convention**: `V{version}__{description}.sql`

**Best Practices**:
- Never modify existing migrations
- Always add new migrations
- Use `validate` in production, not `update`

---

## Messaging with Kafka

### Core Concepts

```
┌─────────────┐    ┌─────────────────────────────────┐    ┌─────────────┐
│  Producer   │───▶│           Kafka Broker          │───▶│  Consumer   │
│             │    │  ┌────────────────────────────┐ │    │             │
│ OrderService│    │  │     Topic: order-events    │ │    │ OrderSaga   │
│             │    │  │ ┌────┐ ┌────┐ ┌────┐      │ │    │             │
│             │    │  │ │ P0 │ │ P1 │ │ P2 │      │ │    │             │
│             │    │  │ └────┘ └────┘ └────┘      │ │    │             │
│             │    │  └────────────────────────────┘ │    │             │
└─────────────┘    └─────────────────────────────────┘    └─────────────┘
```

### Producer Configuration

```java
@Configuration
public class KafkaConfig {
    @Bean
    public ProducerFactory<String, String> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");  // Wait for all replicas
        config.put(ProducerConfig.RETRIES_CONFIG, 3);
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);  // Exactly-once
        return new DefaultKafkaProducerFactory<>(config);
    }
}
```

### Producing Messages

```java
@Component
@RequiredArgsConstructor
public class OrderEventProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public void publishEvent(String topic, String key, Object event) {
        String payload = objectMapper.writeValueAsString(event);

        kafkaTemplate.send(topic, key, payload)
            .whenComplete((result, ex) -> {
                if (ex == null) {
                    log.info("Sent to partition {} offset {}",
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
                } else {
                    log.error("Failed to send", ex);
                }
            });
    }
}
```

### Consumer Configuration

```java
@Bean
public ConsumerFactory<String, String> consumerFactory() {
    Map<String, Object> config = new HashMap<>();
    config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
    config.put(ConsumerConfig.GROUP_ID_CONFIG, "order-service");
    config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);  // Manual commit
    return new DefaultKafkaConsumerFactory<>(config);
}
```

### Consuming Messages

```java
@Component
public class OrderSaga {

    @KafkaListener(topics = "inventory-reserved", groupId = "order-saga")
    public void handleInventoryReserved(
        ConsumerRecord<String, String> record,
        Acknowledgment ack
    ) {
        try {
            InventoryReservedEvent event = objectMapper.readValue(
                record.value(),
                InventoryReservedEvent.class
            );

            // Process event
            processInventoryReserved(event);

            // Manual acknowledgment after successful processing
            ack.acknowledge();

        } catch (Exception e) {
            log.error("Error processing message", e);
            // Don't acknowledge - message will be redelivered
        }
    }
}
```

### Key Concepts

| Concept | Description |
|---------|-------------|
| **Topic** | Named feed to which records are published |
| **Partition** | Ordered, immutable sequence of records |
| **Offset** | Sequential ID for records in a partition |
| **Consumer Group** | Set of consumers sharing the work |
| **Replication Factor** | Number of copies of each partition |

---

## Caching with Redis

### Configuration

```java
@Configuration
@EnableCaching
public class RedisConfig {

    @Bean
    public RedisCacheManager cacheManager(RedisConnectionFactory factory) {
        RedisCacheConfiguration config = RedisCacheConfiguration.defaultCacheConfig()
            .entryTtl(Duration.ofMinutes(10))
            .serializeKeysWith(RedisSerializationContext.SerializationPair
                .fromSerializer(new StringRedisSerializer()))
            .serializeValuesWith(RedisSerializationContext.SerializationPair
                .fromSerializer(new GenericJackson2JsonRedisSerializer()));

        return RedisCacheManager.builder(factory)
            .cacheDefaults(config)
            .build();
    }
}
```

### Cache Service

```java
@Service
@RequiredArgsConstructor
public class OrderCacheService {

    private final RedisTemplate<String, Object> redisTemplate;
    private static final String CACHE_PREFIX = "order:";
    private static final Duration TTL = Duration.ofMinutes(10);

    public void cacheOrder(UUID orderId, OrderResponse order) {
        String key = CACHE_PREFIX + orderId;
        redisTemplate.opsForValue().set(key, order, TTL);
    }

    public Optional<OrderResponse> getCachedOrder(UUID orderId) {
        String key = CACHE_PREFIX + orderId;
        OrderResponse order = (OrderResponse) redisTemplate.opsForValue().get(key);
        return Optional.ofNullable(order);
    }

    public void evictOrder(UUID orderId) {
        String key = CACHE_PREFIX + orderId;
        redisTemplate.delete(key);
    }
}
```

### Cache Annotations

```java
@Service
public class OrderService {

    @Cacheable(value = "orders", key = "#orderId")
    public OrderResponse getOrder(UUID orderId) {
        // Only called if not in cache
        return orderRepository.findById(orderId)
            .map(orderMapper::toOrderResponse)
            .orElseThrow();
    }

    @CachePut(value = "orders", key = "#result.id")
    public OrderResponse updateOrder(Order order) {
        // Always called, result is cached
        return orderMapper.toOrderResponse(orderRepository.save(order));
    }

    @CacheEvict(value = "orders", key = "#orderId")
    public void deleteOrder(UUID orderId) {
        // Removes from cache
        orderRepository.deleteById(orderId);
    }

    @CacheEvict(value = "orders", allEntries = true)
    public void clearCache() {
        // Clears all entries in "orders" cache
    }
}
```

### Cache Strategies

| Strategy | When to Use |
|----------|-------------|
| **Cache-Aside** | Read-heavy, tolerance for stale data |
| **Write-Through** | Consistency critical, write penalty acceptable |
| **Write-Behind** | High write throughput, eventual consistency OK |
| **Read-Through** | Simplified read logic |

---

## API Design

### REST Principles

| Principle | Implementation |
|-----------|----------------|
| **Resources** | `/api/v1/orders` (nouns, not verbs) |
| **HTTP Methods** | GET (read), POST (create), PUT (update), DELETE (remove) |
| **Status Codes** | 200 OK, 201 Created, 400 Bad Request, 404 Not Found, 500 Server Error |
| **HATEOAS** | Include links to related resources |
| **Versioning** | `/api/v1/`, `/api/v2/` |

### Controller Implementation

```java
@RestController
@RequestMapping("/api/v1/orders")
@RequiredArgsConstructor
@Tag(name = "Orders", description = "Order management API")
public class OrderController {

    private final CreateOrderUseCase createOrderUseCase;
    private final GetOrderUseCase getOrderUseCase;

    @PostMapping
    @Operation(summary = "Create a new order")
    @ApiResponses({
        @ApiResponse(responseCode = "201", description = "Order created"),
        @ApiResponse(responseCode = "400", description = "Invalid request")
    })
    public ResponseEntity<OrderResponse> createOrder(
            @Valid @RequestBody CreateOrderRequest request) {

        OrderResponse response = createOrderUseCase.execute(request);

        return ResponseEntity
            .created(URI.create("/api/v1/orders/" + response.id()))
            .body(response);
    }

    @GetMapping("/{id}")
    @Operation(summary = "Get order by ID")
    public ResponseEntity<OrderResponse> getOrder(@PathVariable UUID id) {
        return getOrderUseCase.execute(id)
            .map(ResponseEntity::ok)
            .orElseThrow(() -> new OrderNotFoundException("Order not found: " + id));
    }

    @GetMapping("/customer/{customerId}")
    @Operation(summary = "Get orders by customer")
    public ResponseEntity<Page<OrderResponse>> getOrdersByCustomer(
            @PathVariable UUID customerId,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {

        Pageable pageable = PageRequest.of(page, size, Sort.by("createdAt").descending());
        return ResponseEntity.ok(getOrderUseCase.findByCustomer(customerId, pageable));
    }

    @DeleteMapping("/{id}")
    @Operation(summary = "Cancel an order")
    public ResponseEntity<OrderResponse> cancelOrder(
            @PathVariable UUID id,
            @Valid @RequestBody CancelOrderRequest request) {

        return ResponseEntity.ok(createOrderUseCase.cancel(id, request.reason()));
    }
}
```

### Global Exception Handling

```java
@RestControllerAdvice
@Slf4j
public class GlobalExceptionHandler {

    @ExceptionHandler(OrderNotFoundException.class)
    public ResponseEntity<ErrorResponse> handleOrderNotFound(OrderNotFoundException ex) {
        log.warn("Order not found: {}", ex.getMessage());

        ErrorResponse error = new ErrorResponse(
            "ORDER_NOT_FOUND",
            ex.getMessage(),
            Instant.now()
        );

        return ResponseEntity.status(HttpStatus.NOT_FOUND).body(error);
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ErrorResponse> handleValidationErrors(
            MethodArgumentNotValidException ex) {

        List<String> errors = ex.getBindingResult().getFieldErrors().stream()
            .map(err -> err.getField() + ": " + err.getDefaultMessage())
            .toList();

        ErrorResponse error = new ErrorResponse(
            "VALIDATION_ERROR",
            String.join(", ", errors),
            Instant.now()
        );

        return ResponseEntity.badRequest().body(error);
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ErrorResponse> handleGenericException(Exception ex) {
        log.error("Unexpected error", ex);

        ErrorResponse error = new ErrorResponse(
            "INTERNAL_ERROR",
            "An unexpected error occurred",
            Instant.now()
        );

        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(error);
    }
}
```

### OpenAPI Documentation

```java
@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI customOpenAPI() {
        return new OpenAPI()
            .info(new Info()
                .title("Order Management API")
                .version("1.0")
                .description("API for managing orders in the e-commerce system")
                .contact(new Contact()
                    .name("Development Team")
                    .email("dev@example.com")))
            .addSecurityItem(new SecurityRequirement().addList("bearerAuth"))
            .components(new Components()
                .addSecuritySchemes("bearerAuth",
                    new SecurityScheme()
                        .type(SecurityScheme.Type.HTTP)
                        .scheme("bearer")
                        .bearerFormat("JWT")));
    }
}
```

**Access Swagger UI**: `http://localhost:8080/swagger-ui.html`

---

## Testing Strategy

### Test Pyramid

```
         ┌───────────────┐
         │    E2E Tests  │  ← Few, slow, expensive
         │   (Selenium)  │
         ├───────────────┤
         │  Integration  │  ← Some, medium speed
         │    Tests      │
         ├───────────────┤
         │  Unit Tests   │  ← Many, fast, cheap
         └───────────────┘
```

### Unit Tests

```java
@ExtendWith(MockitoExtension.class)
@DisplayName("OrderServiceImpl Unit Tests")
class OrderServiceImplTest {

    @Mock
    private OrderRepository orderRepository;

    @Mock
    private OrderMapper orderMapper;

    @Mock
    private DomainEventPublisher domainEventPublisher;

    @InjectMocks
    private OrderServiceImpl orderService;

    @Captor
    private ArgumentCaptor<Order> orderCaptor;

    @Test
    @DisplayName("should create order successfully")
    void shouldCreateOrderSuccessfully() {
        // Given (Arrange)
        CreateOrderRequest request = createOrderRequest();
        List<OrderItem> orderItems = createOrderItems();
        Order savedOrder = createMockedOrder();
        OrderResponse expectedResponse = createOrderResponse();

        when(orderMapper.toOrderItems(any())).thenReturn(orderItems);
        when(orderRepository.save(any(Order.class))).thenReturn(savedOrder);
        when(orderMapper.toOrderResponse(any())).thenReturn(expectedResponse);

        // When (Act)
        OrderResponse response = orderService.createOrder(request);

        // Then (Assert)
        assertThat(response).isEqualTo(expectedResponse);
        verify(orderRepository).save(orderCaptor.capture());
        assertThat(orderCaptor.getValue().getCustomerId()).isEqualTo(customerId);
    }

    @Test
    @DisplayName("should throw exception when order not found")
    void shouldThrowExceptionWhenOrderNotFound() {
        // Given
        when(orderRepository.findById(orderId)).thenReturn(Optional.empty());

        // When/Then
        assertThatThrownBy(() -> orderService.confirmOrder(orderId))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("Order not found");
    }
}
```

### Integration Tests with Testcontainers

```java
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
@ActiveProfiles("test")
class OrderApiIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15")
        .withDatabaseName("testdb")
        .withUsername("test")
        .withPassword("test");

    @Container
    static KafkaContainer kafka = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.4.0"));

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private OrderRepository orderRepository;

    @Test
    @DisplayName("should create order via API")
    void shouldCreateOrderViaApi() {
        // Given
        CreateOrderRequest request = new CreateOrderRequest(
            UUID.randomUUID(),
            List.of(new OrderItemDto(UUID.randomUUID(), 2, new BigDecimal("25.00")))
        );

        // When
        ResponseEntity<OrderResponse> response = restTemplate.postForEntity(
            "/api/v1/orders",
            request,
            OrderResponse.class
        );

        // Then
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().status()).isEqualTo(OrderStatus.PENDING);

        // Verify database
        Optional<Order> savedOrder = orderRepository.findById(response.getBody().id());
        assertThat(savedOrder).isPresent();
    }
}
```

### Controller Tests (Web Layer)

```java
@WebMvcTest(OrderController.class)
class OrderControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private CreateOrderUseCase createOrderUseCase;

    @MockBean
    private GetOrderUseCase getOrderUseCase;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    @DisplayName("should create order and return 201")
    void shouldCreateOrderAndReturn201() throws Exception {
        // Given
        CreateOrderRequest request = createOrderRequest();
        OrderResponse response = createOrderResponse();

        when(createOrderUseCase.execute(any())).thenReturn(response);

        // When/Then
        mockMvc.perform(post("/api/v1/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(request)))
            .andExpect(status().isCreated())
            .andExpect(jsonPath("$.id").value(response.id().toString()))
            .andExpect(jsonPath("$.status").value("PENDING"));
    }

    @Test
    @DisplayName("should return 400 for invalid request")
    void shouldReturn400ForInvalidRequest() throws Exception {
        // Given
        CreateOrderRequest invalidRequest = new CreateOrderRequest(null, List.of());

        // When/Then
        mockMvc.perform(post("/api/v1/orders")
                .contentType(MediaType.APPLICATION_JSON)
                .content(objectMapper.writeValueAsString(invalidRequest)))
            .andExpect(status().isBadRequest())
            .andExpect(jsonPath("$.code").value("VALIDATION_ERROR"));
    }
}
```

### Architecture Tests with ArchUnit

```java
@DisplayName("Architecture Tests")
class ArchitectureTest {

    private static JavaClasses importedClasses;

    @BeforeAll
    static void setup() {
        importedClasses = new ClassFileImporter()
            .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .importPackages("com.erincak.orderproject");
    }

    @Test
    @DisplayName("should enforce layered architecture")
    void shouldEnforceLayeredArchitecture() {
        layeredArchitecture()
            .consideringOnlyDependenciesInLayers()
            .layer("API").definedBy("..api..")
            .layer("Application").definedBy("..application..")
            .layer("Domain").definedBy("..domain..")
            .layer("Infrastructure").definedBy("..infrastructure..")

            .whereLayer("API").mayOnlyBeAccessedByLayers("Config")
            .whereLayer("Application").mayOnlyBeAccessedByLayers("API", "Infrastructure", "Config")
            .whereLayer("Domain").mayOnlyBeAccessedByLayers("Application", "Infrastructure", "Config")

            .check(importedClasses);
    }

    @Test
    @DisplayName("domain layer should not depend on infrastructure")
    void domainLayerShouldNotDependOnInfrastructure() {
        noClasses()
            .that().resideInAPackage("..domain..")
            .should().dependOnClassesThat().resideInAPackage("..infrastructure..")
            .check(importedClasses);
    }

    @Test
    @DisplayName("controllers should be named with Controller suffix")
    void controllersShouldBeNamedWithControllerSuffix() {
        classes()
            .that().resideInAPackage("..api.controller..")
            .and().areAnnotatedWith(RestController.class)
            .should().haveSimpleNameEndingWith("Controller")
            .check(importedClasses);
    }
}
```

---

## Observability

### Health Checks (Actuator)

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus
  endpoint:
    health:
      show-details: when_authorized
```

**Endpoints**:
- `/actuator/health` - Application health
- `/actuator/info` - Application info
- `/actuator/metrics` - Metrics
- `/actuator/prometheus` - Prometheus format metrics

### Metrics with Micrometer

```java
@Service
@RequiredArgsConstructor
public class OrderService {

    private final MeterRegistry meterRegistry;

    public OrderResponse createOrder(CreateOrderRequest request) {
        Timer.Sample sample = Timer.start(meterRegistry);

        try {
            OrderResponse response = doCreateOrder(request);

            meterRegistry.counter("orders.created",
                "status", "success").increment();

            return response;

        } catch (Exception e) {
            meterRegistry.counter("orders.created",
                "status", "failure").increment();
            throw e;

        } finally {
            sample.stop(meterRegistry.timer("orders.create.time"));
        }
    }
}
```

### Distributed Tracing

```yaml
management:
  tracing:
    sampling:
      probability: 1.0  # Sample all requests

  otlp:
    tracing:
      endpoint: http://localhost:4318/v1/traces
```

```java
@Service
@RequiredArgsConstructor
public class OrderService {

    private final Tracer tracer;

    public OrderResponse createOrder(CreateOrderRequest request) {
        Span span = tracer.nextSpan().name("create-order").start();

        try (Tracer.SpanInScope ws = tracer.withSpan(span)) {
            span.tag("customerId", request.customerId().toString());

            // Business logic

            span.event("order-saved");
            return response;

        } finally {
            span.end();
        }
    }
}
```

### Logging

```java
@Slf4j
@Service
public class OrderService {

    public OrderResponse createOrder(CreateOrderRequest request) {
        log.info("Creating order for customer: {}", request.customerId());

        try {
            OrderResponse response = doCreateOrder(request);
            log.info("Order created with ID: {}", response.id());
            return response;

        } catch (Exception e) {
            log.error("Failed to create order for customer: {}",
                request.customerId(), e);
            throw e;
        }
    }
}
```

**Logging Configuration**:
```yaml
logging:
  level:
    root: INFO
    com.erincak.orderproject: DEBUG
    org.springframework.data: WARN

  pattern:
    console: "%d{HH:mm:ss.SSS} [%thread] %-5level %logger{36} - %msg%n"
```

---

## Docker & Containerization

### Dockerfile

```dockerfile
# Build stage
FROM eclipse-temurin:21-jdk-alpine AS builder
WORKDIR /app
COPY .mvn/ .mvn/
COPY mvnw pom.xml ./
RUN ./mvnw dependency:go-offline
COPY src ./src
RUN ./mvnw package -DskipTests

# Run stage
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=builder /app/target/*.jar app.jar

# Non-root user for security
RUN addgroup -g 1001 appgroup && \
    adduser -u 1001 -G appgroup -D appuser
USER appuser

EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
```

### Docker Compose

```yaml
version: '3.8'

services:
  order-service:
    build: .
    ports:
      - "8080:8080"
    environment:
      - SPRING_PROFILES_ACTIVE=prod
      - SPRING_DATASOURCE_URL=jdbc:postgresql://postgres:5432/orderdb
      - SPRING_KAFKA_BOOTSTRAP_SERVERS=kafka:9092
      - SPRING_REDIS_HOST=redis
    depends_on:
      postgres:
        condition: service_healthy
      kafka:
        condition: service_started
      redis:
        condition: service_started
    networks:
      - order-network

  postgres:
    image: postgres:15-alpine
    environment:
      POSTGRES_DB: orderdb
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
    volumes:
      - postgres_data:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres"]
      interval: 5s
      timeout: 5s
      retries: 5
    networks:
      - order-network

  kafka:
    image: confluentinc/cp-kafka:7.4.0
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    depends_on:
      - zookeeper
    networks:
      - order-network

  zookeeper:
    image: confluentinc/cp-zookeeper:7.4.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
    networks:
      - order-network

  redis:
    image: redis:7-alpine
    networks:
      - order-network

volumes:
  postgres_data:

networks:
  order-network:
    driver: bridge
```

---

## Interview Questions

### Architecture Questions

**Q: What is Hexagonal Architecture and why did you use it?**
> Hexagonal Architecture (Ports & Adapters) separates business logic from infrastructure concerns. The domain core is at the center, surrounded by ports (interfaces) that connect to adapters (implementations). This makes the system testable, maintainable, and allows changing infrastructure without affecting business logic.

**Q: What are the layers in your architecture?**
> 1. **API Layer**: REST controllers, exception handlers
> 2. **Application Layer**: Use cases, DTOs, mappers, orchestration
> 3. **Domain Layer**: Entities, value objects, domain events, repository interfaces
> 4. **Infrastructure Layer**: Database, messaging, caching implementations

**Q: Why did you move OrderService from domain to application layer?**
> The OrderService was using DTOs (CreateOrderRequest, OrderResponse) which are application layer concerns. In DDD, the domain layer should only contain pure business logic without dependencies on external concerns. Moving it to the application layer maintains the clean architecture boundary.

### Design Pattern Questions

**Q: What is the Saga pattern and why did you use it?**
> Saga is a pattern for managing distributed transactions across microservices. Instead of ACID transactions, it uses a sequence of local transactions with compensating actions for rollbacks. I used it to coordinate Order → Inventory → Payment flow with compensation if any step fails.

**Q: Explain the Transactional Outbox pattern.**
> Outbox pattern ensures reliable event publishing by storing events in the same database transaction as the business operation. A separate process polls the outbox table and publishes to Kafka. This guarantees at-least-once delivery without distributed transactions.

**Q: What is the State Machine pattern in your Order entity?**
> The OrderStatus enum with `canTransitionTo()` method implements a state machine. It defines valid transitions (PENDING→CONFIRMED, CONFIRMED→SHIPPED, etc.) and prevents invalid ones. This ensures orders follow a correct lifecycle.

### DDD Questions

**Q: What is an Aggregate Root?**
> An aggregate root is the entry point to an aggregate (cluster of related objects). In this project, Order is the aggregate root. All modifications to OrderItems must go through Order. External entities can only reference the aggregate root, not its internal objects.

**Q: Explain Domain Events in your system.**
> Domain events represent something that happened (OrderCreated, OrderConfirmed). They're registered during state changes and published after the transaction commits. This decouples the domain from side effects and enables event-driven architecture.

**Q: Why use Value Objects for OrderItem?**
> Value objects are defined by their attributes, not identity. OrderItem (productId, quantity, unitPrice) doesn't need its own identity - two items with the same values are equal. Using @Embeddable makes them part of the Order aggregate.

### Technical Questions

**Q: How do you prevent the N+1 problem?**
> Using `JOIN FETCH` in JPQL queries or `@EntityGraph`. For example, `findByIdWithItems()` uses `LEFT JOIN FETCH o.items` to load order and items in one query instead of N+1 queries.

**Q: Explain your caching strategy.**
> I use Redis for caching with Cache-Aside pattern. On read, check cache first; if miss, load from DB and cache. On write, update DB and invalidate cache. TTL of 10 minutes prevents stale data.

**Q: How do you ensure message delivery in Kafka?**
> - Producer: `acks=all` waits for all replicas, `enable.idempotence=true` prevents duplicates
> - Consumer: Manual acknowledgment after successful processing
> - Outbox pattern for guaranteed publishing

**Q: What's the purpose of @Transactional(readOnly = true)?**
> It optimizes read operations by:
> - Skipping dirty checking
> - Allowing multiple queries in single session
> - Some databases route to read replicas
> - Prevents accidental modifications

### Testing Questions

**Q: Explain your testing strategy.**
> - **Unit tests**: Test business logic in isolation with mocks (Mockito)
> - **Integration tests**: Test full flow with real database/Kafka (Testcontainers)
> - **Architecture tests**: Enforce design rules (ArchUnit)
> - **Controller tests**: Test HTTP layer (@WebMvcTest)

**Q: Why use Testcontainers?**
> Testcontainers provides real database/Kafka instances in Docker for integration tests. This catches issues that mocks miss, like SQL syntax errors, Kafka serialization, etc. Tests are reliable and reproducible.

### Performance Questions

**Q: How would you scale this system?**
> - **Horizontal scaling**: Multiple service instances behind load balancer
> - **Database**: Read replicas, connection pooling, indexes
> - **Kafka**: Increase partitions for parallel consumption
> - **Caching**: Distributed Redis cluster
> - **Eventual consistency**: Accept async processing where possible

**Q: What observability tools do you use?**
> - **Metrics**: Micrometer with Prometheus endpoint
> - **Tracing**: OpenTelemetry for distributed tracing
> - **Logging**: Structured logs with correlation IDs
> - **Health checks**: Spring Actuator endpoints

---

## Quick Reference

### Commands

```bash
# Build
./mvnw clean package

# Run tests
./mvnw test

# Run with profile
./mvnw spring-boot:run -Dspring-boot.run.profiles=dev

# Docker build & run
docker-compose up -d

# Access Swagger
open http://localhost:8080/swagger-ui.html

# Check health
curl http://localhost:8080/actuator/health
```

### Key Files

| File | Purpose |
|------|---------|
| `pom.xml` | Maven dependencies and build config |
| `application.yml` | Main configuration |
| `OrderController.java` | REST API endpoints |
| `Order.java` | Main domain entity |
| `OrderServiceImpl.java` | Business logic |
| `OrderSaga.java` | Distributed transaction handling |
| `ArchitectureTest.java` | Architecture validation |

---

**Remember**: This project demonstrates enterprise patterns. In interviews, focus on explaining WHY you made these choices, not just what they are. Show you understand the trade-offs!

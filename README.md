# Stream Orders: Kafka Playground

Welcome to **Stream Orders**!

This is a simple, project designed to understand how **Apache Kafka** works. Imagine a busy online store where orders are flying in every second—this project simulates that flow using Python and Docker.

---

## The Moving Parts

Here is what's under the hood:

### 1. The Messenger (Kafka Service)

I run a **Kafka Broker** using Docker. Think of this as the post office or the central nervous system. It receives messages and holds onto them until someone is ready to read them.

* **Cool Tech**: I am using **KRaft mode**, which means no ZooKeeper (one less thing to worry about!).

### 2. The Shop (Producer)

The script `producer.py` creates the chaos!

* It acts like a busy e-commerce backend.
* It generates **random orders** (Laptops, Mice, Keyboards) every second.
* It sends these orders to Kafka on a topic called `order-topic`.

### 3. The Tracker (Consumer)

The script `tracker-items.py` is the diligent worker.

* It sits and listens to the `order-topic`.
* Whenever a new order arrives, it picks it up and processes it (prints it out).

---

## How Data Flows

Here is a simple map of how the data travels:

```mermaid
graph LR
    P["Shop (producer.py)"] -->|Sends Order| K["Kafka Broker (Topic: order-topic)"]
    K -->|Delivers Order| C["Tracker (tracker-items.py)"]
```

---

## Let's Run It

Follow these steps to see the magic happen:

### Step 1: Wake up Kafka

First, I need to spin up the infrastructure.

```bash
docker-compose up -d
```

> *Give it a few seconds to wake up completely.*

### Step 2: Start the Tracker

Open a terminal window. This will be your **"Monitoring"** screen.

```bash
python tracker-items.py
```

*It will sit and wait faithfully for messages...*

### Step 3: Open the Shop

Open a **second** terminal window. This will be your **"Action"** screen.

```bash
python producer.py
```

*Boom! You should see orders generating in this window, and immediately appearing in the Tracker window!*

### Step 4: Cleanup

When you are done, just hit `Ctrl+C` in the python scripts. To stop Kafka:

```bash
docker-compose down
```

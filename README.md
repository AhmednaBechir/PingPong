# RabbitMQ Coordination Algorithms

In this project, we implement several coordination mechanisms using **RabbitMQ**.

## 1. Coordination Schemes

First, we map the coordination notions seen in class to RabbitMQ concepts.  
The following schemes are implemented:

- **Direct communication (Client–Server)** — package `client_server`
- **Message Oriented Middleware (MOM)** — package `MOM`
- **Publish–Subscribe** — package `publish_subscribe`

## 2. Ping-Pong Algorithm

We implement the **ping-pong algorithm** presented in class using RabbitMQ queues.  
Two nodes exchange messages (`PING`, `PONG`, `GO_AHEAD`, `WANT_PING`) according to the rules of the algorithm and maintain an internal state machine.

---

## 3. Bonus Algorithms

### Ring Election Algorithm

The **ring election algorithm** elects the node with the **smallest ID**.  
It is implemented in the class `RingElectionNode`.

Each node runs with:

```
<id> <name> <inQueue> <outQueue>
```

Nodes form a **logical ring**: each node receives messages from its predecessor and sends them to its successor.

When an election starts, a node sends:

```
ELECTION:<candidateId>:<initiatorId>
```

Each node compares the received ID with its own and forwards the **smaller one**.  
When the message returns to the initiator, the result is known. The elected node is then announced with:

```
ELECTED:<id>
```

This message circulates once so that every node learns the result.

---

### Tree Construction with RabbitMQ

The tree topology is created by the class `TreeWithRabbitMQ`.

The program reads an **adjacency matrix** from a file (for example `tree.txt`).  
From this matrix, the neighbors of each node are determined.

Before instantiating the tree, the program verifies that the matrix represents a valid tree:

- the matrix is **symmetric**
- the graph has **n − 1 edges**
- the graph is **connected**

For every edge `{i,j}`, two queues are created:

```
q_i_j
q_j_i
```

These queues allow **bidirectional communication** between nodes.  
Each node listens on its incoming queues and can send messages to its neighbors.

---

### Diffusion on a Tree

The diffusion algorithm is implemented in the class `TreeDiffusion`.  
Its goal is to propagate a message from a **root node** to all other nodes.

Execution format:

```
TreeDiffusion <treeFile> <rootNode> <mode> <message>
```

Example:

```
TreeDiffusion tree.txt 0 simple hello
```

The root node sends:

```
DIFFUSE:<message>
```

When a node receives this message for the **first time**:

- it records the sender as its **parent**
- it forwards the message to all neighbors except the parent

Two versions are implemented:

**Simple diffusion**

The message propagates through the tree until every node receives it.

**Diffusion with acknowledgements**

Nodes send `ACK` messages to their parent once all children have received the diffusion message.  
The algorithm finishes when the root receives all acknowledgements.

---

## 4. Compilation and Execution

### Compilation

From the `src` directory:

```
make compile
```

This compiles all `.java` files using the RabbitMQ library located in `../lib`.

---

### Running the Ping-Pong Algorithm

Open **three terminals**.

Terminal 1:

```
make pingA
```

Terminal 2:

```
make pingB
```

Terminal 3 (start the algorithm):

```
make startPing
```

---

### Running the Ring Election Algorithm

Open **three terminals**.

Terminal 1:

```
make ring1
```

Terminal 2:

```
make ring2
```

Terminal 3:

```
make ring3
```

One node automatically initiates the election.

---

### Running the Tree Instantiation

```
make tree
```

This reads the topology from `tree.txt` and instantiates the RabbitMQ communication structure.

---

### Running the Diffusion Algorithm

Simple diffusion:

```
make diffusion-simple
```

Diffusion with acknowledgements:

```
make diffusion-ack
```
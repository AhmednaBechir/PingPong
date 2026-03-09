In this project, we will be doing multiple things.

First, we will map the coordination notions we saw in class to RabbitMQ concepts. This means we will implement each of the following coordination schemes in RabbitMQ :
- direct communication (Client-Server) in the package "client_server"
- Two entities communicating through a queue (MOM) in the package "MOM"
- Publish-Subscribe in the package "publish_subscribe"

Second, we will implement the ping-pong algorithm(seen in class) with RabbitMQ.

Third, we will implement each of the three bonuses :

Ring Election Algorithm
The ring election algorithm elects the node with the smallest ID. It is implemented in the class RingElectionNode.
Each node runs with:
<id> <name> <inQueue> <outQueue>
Nodes form a logical ring: each node receives from its predecessor and sends to its successor.
When an election starts, a node sends:
ELECTION:<candidateId>:<initiatorId>
Each node compares the received ID with its own and forwards the smaller one. When the message returns to the initiator, the election result is known. The elected node is then announced with:
ELECTED:<id>
which circulates once so every node learns the result.

Tree Construction with RabbitMQ
The tree is created by the class TreeWithRabbitMQ.
The program reads an adjacency matrix from a file (tree.txt). From this matrix, the neighbors of each node are determined.
Before building the tree, the program checks that the matrix represents a valid tree:
symmetric matrix
n − 1 edges
graph connectivity
For every edge {i,j}, two queues are created:
q_i_j
q_j_i
This allows bidirectional communication between nodes. Each node then listens on its incoming queues and can send messages to its neighbors.

Diffusion on a Tree
The diffusion algorithm is implemented in the class TreeDiffusion. Its goal is to propagate a message from a root node to all other nodes.
Execution format:
TreeDiffusion <treeFile> <rootNode> <mode> <message>
Example:
TreeDiffusion tree.txt 0 simple hello
The root sends:
DIFFUSE:<message>
When a node receives this message for the first time:
it records the sender as its parent
it forwards the message to all neighbors except the parent
Two versions are implemented:
Simple diffusion: message propagates through the tree.
Diffusion with acknowledgements: nodes send ACK messages back to their parent once all children have received the diffusion. The process finishes when the root receives all acknowledgements.



Fourth, How to compile and run
Compilation
From the src directory:
make compile
This compiles all .java files using the RabbitMQ library located in ../lib.

Running the Ping-Pong Algorithm
Open three terminals.
Terminal 1:
make pingA
Terminal 2:
make pingB
Terminal 3 (start the algorithm):
make startPing

Running the Ring Election Algorithm
Open three terminals.
Terminal 1:
make ring1
Terminal 2:
make ring2
Terminal 3:
make ring3
One node starts the election automatically.

Running the Tree Instantiation
make tree
This reads the topology from tree.txt and instantiates the corresponding RabbitMQ communication structure.
Running the Diffusion Algorithm
Simple diffusion:
make diffusion-simple
Diffusion with acknowledgements:
make diffusion-ack
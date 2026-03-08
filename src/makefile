
SRC=.
LIB=../lib/*
JAVAC=javac
JAVA=java


compile:
	$(JAVAC) -cp "$(LIB)" *.java


run:
	$(JAVA) -cp ".:$(LIB)" $(CLASS) $(ARGS)


pingA:
	$(JAVA) -cp ".:$(LIB)" PingPonger 1 A reqA qBA qAB

pingB:
	$(JAVA) -cp ".:$(LIB)" PingPonger 2 B reqB qAB qBA

startPing:
	$(JAVA) -cp ".:$(LIB)" StartRequester reqA

ring1:
	$(JAVA) -cp ".:$(LIB)" RingElectionNode 5 N1 q31 q12 start

ring2:
	$(JAVA) -cp ".:$(LIB)" RingElectionNode 8 N2 q12 q23

ring3:
	$(JAVA) -cp ".:$(LIB)" RingElectionNode 2 N3 q23 q31

tree:
	$(JAVA) -cp ".:$(LIB)" TreeWithRabbitMQ tree.txt

diffusion-simple:
	$(JAVA) -cp ".:$(LIB)" TreeDiffusion tree.txt 0 simple hello

diffusion-ack:
	$(JAVA) -cp ".:$(LIB)" TreeDiffusion tree.txt 0 ack hello
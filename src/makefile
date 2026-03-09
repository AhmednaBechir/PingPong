
SRC=.
LIB=../lib/*
JAVAC=javac
JAVA=java


compile:
	$(JAVAC) -cp "$(LIB)" *.java

# To compile : make compile

#---------------------------------------------
run:
	$(JAVA) -cp ".:$(LIB)" $(CLASS) $(ARGS)


#---------------------------------------------

#To run the first algorith Ping-Pong
# in terminal 1 : make pingA
pingA:
	$(JAVA) -cp ".:$(LIB)" PingPonger 1 A reqA qBA qAB

# in terminal 2 : make pingB
pingB:
	$(JAVA) -cp ".:$(LIB)" PingPonger 2 B reqB qAB qBA

# in terminal 3 : make startPing
startPing:
	$(JAVA) -cp ".:$(LIB)" StartRequester reqA

#----------------------------------------------

# To run the second algorithm Ring Election
# in terminal 1 : make ring1
ring1:
	$(JAVA) -cp ".:$(LIB)" RingElectionNode 5 N1 q31 q12 start

# in terminal 2 : make ring2
ring2:
	$(JAVA) -cp ".:$(LIB)" RingElectionNode 8 N2 q12 q23

# in terminal 3 : make ring3
ring3:
	$(JAVA) -cp ".:$(LIB)" RingElectionNode 2 N3 q23 q31

#-----------------------------------------------
# To run the third algorithm Tree 
# in terminal : make tree
tree:
	$(JAVA) -cp ".:$(LIB)" TreeWithRabbitMQ tree.txt

#-------------------------------------------------

# To run the fourth algorithm Diffusion
#	in terminal 1: make diffusion-simple
diffusion-simple:
	$(JAVA) -cp ".:$(LIB)" TreeDiffusion tree.txt 0 simple hello

# in terminal 2: make diffusion-ack
diffusion-ack:
	$(JAVA) -cp ".:$(LIB)" TreeDiffusion tree.txt 0 ack hello

clean:
	rm -f *.class
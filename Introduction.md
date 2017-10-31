In order for a calculation to be performed in parallel, it is necessary that the complete calculation can be broken up into smaller parts which can each be implemented independently.
These parallel calculations are performed in the _reduce_ phase of map-reduce while the _map_ phase is responsible for breaking the work into these independent parts.
In order that the results from the _reduce_ phase can be collated and/or aggregated, it is usually convenient for each portion of the calculation to be identified by a unique key (we will call the type of these keys _K2_).
The data required for each portion is typically of many similar elements. We will call the type of these elements _W_. Thus the natural intermediate data structure (for the _shuffle_ phase, see below) which results from
the _map_ stage and is used as input to the _reduce_ stage is:

    Map[K2, Seq[W]]
    
Thus the first job of designing an application to use map-reduce is to figure out the types _K2_ and _W_. If you are chaining map-reduce operations together, then the input to stage _N_+1
will be of the same form as the output of stage _N_. Thus, in general, the input to the map-reduce process is a map of key-value pairs. We call the type of the key _K1_ and the type of
the value _V1_. Thus the input to the map stage is, in general:

    Map[K1,V1]
    
For the first stage, there is usually no appropriate key so instead we pass in a message of the following form (which is more or less equivalent to _Map[Unit,V1]_):

	Seq[V1]
	
The reduction stage, as we have already seen, starts with information in the form of _Map[K2,Seq[W]]_ and the work is divided up and sent to each of the reducers. Thus each reducer takes as input (via a message) the following tuple:

	(K2,Seq[W])
	
 The result of each reduction is a tuple of the following form:
 
	(K2,V2)
	
where _V2_ is the aggregate of all of the _W_ elements.

Note that the reason that _W_ is not called _V2_ and _V2_ is not called _V3_ is because _W_ is an internal type. It is not a factor in the incoming or outgoing messages from the _Master_.

Of course, it's possible that there are insufficient reducers available for each of the keys. The way this project deals with that situation is simply to start sending messages to the available actors again.
In general, the so-called _shuffle_ phase which precedes the _reduce_ phase is able to pick and choose how to make the best match between the key value _k_ and a particular reducer. This might be based
on locality of data referenced by the values in the sequence. Or some other criterion with a view to load-balancing. However, this project does not currently make any such decisions so the _shuffle_ phase is really non-existent: messages
(one per key) are simply sent out to reducers in sequence.
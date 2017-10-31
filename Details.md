Master
------

The _Master_ (or one its three siblings) is the only class which an application needs to be concerned with. The _Master_, itself an actor, creates a mapper and a number of reducers as appropriate on startup and destroys them at the end.
The input message and the constructor format are slightly different according to which form of the _Master_ (see below) you are employing.

Generally, there are five polymorphic types which describe the definition of _Master_: _K1, V1, K2, W,_ and _V2_. Of these, _W_ is not involved in messages going to or from the master--it is internal only.
And, again generally, the constructor for the _Master_ takes the following parameters:

* _config: Config_
* _f: (K1,V1)=>(K2,W)_
* _g: (V2,W)=>V2_
* _z: ()=>V2_

where

* _config_ is used for various configuration settings, such as the number of reducers to be created;
* _f_ is described in _Mapper_ below
* _g_ and _z_ are described in _Reducer_ below

There are actually four _Master_ types to accommodate different situations. The first map-reduce stage in a pipeline (as mentioned above) does not involve _K1_. Therefore, two of the _master_ types are of this "first" type.
Next, there is a difference between the pure reducers which require that these are treated separately (see section on _Reducer_ below). This creates another pairing of master forms: the "fold" variations.
Thus, we have four forms of _Master_ all told:

* _Master_
* _Master_First_
* _Master_Fold_
* _Master_First_Fold_

The "fold" variations require the _z_ parameter, whereas the other variations do not. Thus the non-"fold" variations require that _Z2_ be a super-type of _W_ (as required by _reduceLeft_).

The "first" variations do not require a _K1_ to be defined (it defaults to _Unit_) and see below in _Mapper_ for the difference in input message types.

The __input message__ type for the "first" variations is: _Seq[V1]_ while the input message type for the non-"first" variations is _Map[K1,V1]_.
    
The __output message__ type is always _Response[K2,V2]_. The _Response_ type is defined thus:

	case class Response[K,V](left: Map[K,Throwable], right: Map[K,V]) {
	  def size = right.size
	}

where _K_ represents _K2_ and _V_ represents _V2_. As you can see, the results of applying the reductions are preserved whether they are successes or failures. The _right_ value of the response is the collation of the successful reductions, while the _left_ value represents all of the exceptions that were thrown (with their corresponding key). 

Mapper
-----

The _Mapper_ class is a sub-class of _Actor_. In general, the _Mapper_ takes the following polymorphic types: _[K1,V1,K2,W]_.

The constructor takes a function _f_ of type _(K1,V1)=>(K2,W)_, that's to say it is a function which transforms a _(K1,V1)_ tuple into a _(K2,W)_ tuple.

The incoming message is of the form: _Incoming[K,V]_ where _Incoming_ is essentially a wrapper around the input (but in sequence/tuple form) and is defined thus:

	case class Incoming[K, V](m: Seq[(K,V)])

Where, in practice, _K=K1_ and _V=V1_. For the first-stage map-reduce processes, _K1_ is assumed to be _Unit_. And so you can see the reason for making the input in the form of a wrapper around _Seq[(K1,V1)]_. If the keys are unique then this is 100% two-way convertible with a _Map[K1,V1]_. But since the _K1_ keys can sometimes be missing entirely, we cannot properly form a _Map_. A _Map_ can always be represented as _Seq[Tuple2]_, however.

It makes sense that the output from the reducer phase and, ultimately the master, recalls both successful calls to the reducer and failures. This follows from the independent nature of the reduce phase.
But what about errors in the mapper phase? If the mapper fails on even one input tuple, the entire mapping process is pretty much trashed. What would be the point of continuing on to do the reduce phase after a mapper error?
That is indeed the normal way of things: if there are any failures in mapping, the whole mapping fails. The form of (successful) output is _Map[K2,Seq[W]]_ while any failure outputs a _Throwable_ (this is all part of the _Future_ class behavior). 

Nevertheless, there is an alternative form of mapper called _Mapper_Forgiving_ which will return (to the master) both (as a tuple) the successful output and a sequence of _Throwable_ objects.
This behavior is turned on my setting _forgiving_ to true in the configuration.

Reducer
-------

The _Reducer_ class is a sub-class of _Actor_. In general, the _Reducer_ takes the following polymorphic types: _[K2,W,V2]_.

The constructor takes a function _g_ of type _(V2,W)=>V2_, that's to say it is a function which recursively combines an accumulator of type _V2_ with an element of type _W_, yielding a new value for the accumulator. That's to say, _g_ is passed to the _reduceLeft_ method of _Seq_.

The incoming message is of the form: _Intermediate[K2,W]_ where Intermediate is essentially a wrapper around the input and is defined thus:

	case class Intermediate[K, V](k: K, vs: Seq[V])

Where, in practice, _K=K2_ and _V=W_. There is an alternative form of reducer: _Reducer_Fold_  This type is designed for the situation where _V2_ is _not_ a super-type of _W_ or where there is no natural function to combine a _V2_ with a _W_. In this case, we must use the _foldLeft_ method of _Seq_ instead of the _reduceLeft_ method. This takes an additional function _z_ which is able to initialize the accumulator. 
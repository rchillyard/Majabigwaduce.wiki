The set of Master classes can of course be used by applications exactly as described above.
However, there is a more convenient, functional form based on the trait _MapReduce_ which is defined thus:

	trait MapReduce[T,K2,V2] extends Function1[Seq[T],Future[Map[K2,V2]]] {
	    def compose[K3,V3](mr: MapReduce[(K2,V2),K3,V3]): MapReduce[T,K3,V3] = MapReduceComposed(this,mr)
	    def compose[S>:V2](r: Reduce[V2,S])(implicit executionContext: ExecutionContext): Function1[Seq[T],Future[S]]= { ts => for (v2K2m <- apply(ts); s = r.apply(v2K2m)) yield s }
	    def ec: ExecutionContext
	}

This trait casts the map-reduce process as a simple function: one which takes a _Seq[T]_ and results in a (future of) _Map[K2,V2]_ where _T_ is either _V1_ in the case of the first stage of a map-reduce pipeline or _(Kn,Vn)_ in the case of the subsequent (nth) stage. There are four case classes which implement this trait (and which should be specified by the application programmer):

* _MapReduceFirst_
* _MapReducePipe_
* _MapReduceFirstFold_
* _MapReducePipeFold_

Additionally, there is the _MapReduceComposed_ case class which is created by invoking the _compose_ method. A pipeline of map-reduce stages can thus be composed by using the _compose_ method of _MapReduce_. Such a pipeline may be (optionally) terminated by composing with a _Reduce_ instance which combines the values of the final _Map[Kn,Vn]_ into a single _S_ value (where _S_ is a super-class of _Vn_).

Thus a pipeline in functional form is a closure which captures all of the functions, and their parameters which are in scope at the time of defining the pipeline.

See the _CountWords_ example (below). 
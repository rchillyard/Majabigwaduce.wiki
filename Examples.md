There are several examples provided (in the examples directory):

* CountWords: a simple example which counts the words in documents and can provide a total word count of all documents.
* WebCrawler: a more complex version of the same sort of thing.

CountWords
----------

Here is the _CountWords_ app. It actually uses a "mock" URI rather than the real thing, but of course, it's simple to change it to use real URIs. I have not included the mock URI code:

	object CountWords extends App {
	  val configRoot = ConfigFactory.load
	  implicit val config = configRoot.getConfig("CountWords")
	  implicit val system = ActorSystem(config.getString("name"))   
	  implicit val timeout: Timeout = getTimeout(config.getString("timeout"))
	  import ExecutionContext.Implicits.global
	  def init = Seq[String]()
	  val stage1= MapReduceFirstFold(
	      {(q,w: String) => val u = MockURI(w); (u.getServer, u.content)},
	      {(a: Seq[String],v: String)=>a:+v},
	      init _
	    )
	  val stage2 = MapReducePipe(
	      {(w: URI, gs: Seq[String])=>(w, (for(g <- gs) yield g.split("""\s+""").length) reduce(_+_))},
	      {(x: Int, y: Int)=>x+y},
	      1
	    )
	  val stage3 = Reduce[Int,Int]({_+_})
	  val countWords = stage1 compose stage2 compose stage3
	  val ws = if (args.length>0) args.toSeq else Seq("http://www.bbc.com/doc1", "http://www.cnn.com/doc2", "http://default/doc3", "http://www.bbc.com/doc2", "http://www.bbc.com/doc3")  
	  countWords.apply(ws).onComplete {
	    case Success(n) => println(s"total words: $n"); system.terminate
	    case Failure(x) => Console.err.println(s"Map/reduce error: ${x.getLocalizedMessage}"); system.terminate
	  }
	}
	
It is a three-stage map-reduce problem, including a final reduce stage.

Stage 1 takes a _Seq[String]_ (representing URIs) and produces a _Map[URI,Seq[String]]_.
The mapper for the first stage returns a tuple of the _URI_ (corresponding to the server for the string) and the content of the resource defined by the string.
The reducer simply adds a _String_ to a _Seq[String]_.
There is additionally an _init_ function which creates an empty _Seq[String]_.
The result of the first stage is a map of _URI->Seq[String]_ where the key represents a server and the value elements are the contents of the documents read from that server. 

Stage 2 takes the result of the first stage and produces a _Map[URI,Int]_.
The second stage mapper takes the _URI_ and _Seq[String]_ from the first stage and splits each string on white space, getting the number of words, then returns the sum of the lengths.
In practice (if you are using just the three default args), these sequences have only one string each.
The second stage reducer simply adds together the results of the mapping phase.
The result of stage 2 is a map of _URI->Int_.

Stage 3 (a terminating stage which produces simply a value) takes the map resulting from stage 2 but simply sums the values (ignoring the keys) to form a grand total.
This value of _Int_ which results is printed using _println_.

Note that the first stage uses _MapReduceFirstFold_, the second stage uses _MapReducePipe_, and the third (terminating) stage uses _Reduce_.

If the names of variables look a bit odd to you, then see my "ScalaProf" blog: http://scalaprof.blogspot.com/2015/12/naming-of-identifiers.html

WebCrawler
----------

Here is the web crawler example app:

	object WebCrawler extends App {
	  val configRoot = ConfigFactory.load
	  implicit val config = configRoot.getConfig("WebCrawler")
	  implicit val system = ActorSystem(config.getString("name"))   
	  implicit val timeout: Timeout = getTimeout(config.getString("timeout"))
	  import ExecutionContext.Implicits.global
	  val ws = if (args.length>0) args.toSeq else Seq("http://www.htmldog.com/examples/")
	  def init = Seq[String]()
	  val stage1: MapReduce[String,URI,Seq[String]] = MapReduceFirstFold(
	      {(q, w: String) => val u = new URI(w); (getHostURI(u), u)},
	      {(a: Seq[String],v: URI)=> val s = Source.fromURL(v.toURL).mkString; a:+s},
	      init _
	    )
	  val stage2 = MapReducePipeFold(
	      {(w: URI, gs: Seq[String])=>(w, (for(g <- gs) yield getLinks(w,g)) reduce(_++_))},
	      {(a: Seq[String],v: Seq[String])=>a++v},
	      init _,
	      1
	    )
	  val stage3 = Reduce[Seq[String],Seq[String]]({_++_})
	  val crawler = stage1 compose stage2 compose stage3  
	  val f = doCrawl(ws,Seq[String](),2) transform ({n: Seq[String] => println(s"total links: ${n.length}"); system.terminate}, {x: Throwable=>system.log.error(x,"Map/reduce error (typically in map function)"); x})
	  Await.result(f,10.minutes)
	  private def doCrawl(us: Seq[String], all: Seq[String], depth: Int): Future[Seq[String]] =
	    if (depth<0) Future(all)
	    else {
	      val (in, out) = us.partition { u => all.contains(u) }
	      for (ws <- crawler(cleanup(out)); gs <- doCrawl(ws.distinct, (all++us).distinct, depth-1)) yield gs
	    }
	  // For the other methods required, please see the project source code on github.
	}
  
The application is somewhat similar to the _CountWords_ app, but because of the much greater load in reading all of the documents at any level of recursion, the first stage
performs the actual document reading during its reduce phase. However, it also has three stages.

The three stages combined as a pipeline called _crawler_ are invoked recursively by the method _doCrawl_.

Because you cannot predict in advance what problems you will run into with badly formed (or non-existent) links, it is better to run this app in forgiving mode.
Expect about 250 links to be visited given the default value of _ws_ and depth of 2.
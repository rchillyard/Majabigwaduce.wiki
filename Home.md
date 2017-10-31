## Welcome to the Majabigwaduce wiki!

Majabigwaduce\* (aka _Akka/MapReduce_) is a framework for implementing map-reduce using [Scala](http://www.scala-lang.org) and [Akka](http://akka.io) actors.
I tried to use only the intrinsic notion of map and reduce. Thus it is not exactly like Hadoop's map-reduce (although it is similar).

__Why__ would anyone want to do map-reduce using actors? It's a good question. For me, it arose initially because I needed an example of using actors for the class I was teaching on Scala and Big Data.
I also wanted to ensure that the students understood the essence of map-reduce rather than some derived version of it.
Of course, it turns out that it's a perfect application for actors and indeed demonstrates many of the proper techniques to be used when programming with (Akka) actors.

\* Majabigwaduce was the Native American name for the site of the battle of Penobscot Bay, Maine in 1779, see [Penobscot Expedition](https://en.wikipedia.org/wiki/Penobscot_Expedition)

## Learning more about _Majabigwaduce_

[API](https://github.com/rchillyard/Majabigwaduce/tree/master/api/index.html)

[[Introduction]]

[[Details(Master,Mapper,Reducer)|Details]]

[[Functional Map Reduce]]

[[Configuration]]

[[Dependencies]]

[[Examples(CountWords,WebCrawler)|Examples]]

[[Future enhancements]]
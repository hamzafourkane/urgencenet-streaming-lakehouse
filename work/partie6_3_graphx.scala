// UrgenceNet.ma - Partie 6 (étape 3) : analyse avec GraphX (Scala / RDD), lancée par spark-shell -i.
// Mêmes sommets et arêtes que GraphFrames, relus depuis le Parquet exporté à l'étape 1.
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object TransferGraph extends Serializable {
  val Out = "s3a://lake/gold/graph_analysis"
  val MaxIterations = 50
  val Tolerance = 1e-4
  val Parts = 2 // petit graphe (40 sommets) : inutile de le découper davantage
  val Reset = 0.15

  /** PageRank pondéré : chaque sommet répartit son rang selon la part de chaque destination dans ses transferts.
    * Rangs normalisés pour que leur somme soit le nombre de sommets, comme dans GraphX. */
  def weightedPageRank(g: Graph[String, Double]): (RDD[(VertexId, Double)], Int) = {
    val outWeight = g.aggregateMessages[Double](t => t.sendToSrc(t.attr), _ + _)
    // Attribut de sommet : (rang, variation depuis l'itération précédente)
    var ranks: Graph[(Double, Double), Double] = g.outerJoinVertices(outWeight)((_, _, w) => w.getOrElse(0.0))
      .mapTriplets(t => t.attr / t.srcAttr).mapVertices((_, _) => (1.0, 1.0)).cache()
    var delta = Double.MaxValue
    var iterations = 0
    while (delta > Tolerance && iterations < MaxIterations) {
      val received = ranks.aggregateMessages[Double](t => t.sendToDst(t.srcAttr._1 * t.attr), _ + _, TripletFields.Src)
      val previous = ranks
      ranks = previous.outerJoinVertices(received) { (_, old, m) =>
        val r = Reset + (1 - Reset) * m.getOrElse(0.0); (r, math.abs(r - old._1))
      }.cache()
      // Matérialiser sommets ET arêtes avant de libérer l'itération précédente, sinon Spark recalcule tout le lineage
      delta = ranks.vertices.map(_._2._2).max()
      ranks.edges.foreachPartition(_ => ())
      previous.unpersist(false)
      iterations += 1
    }
    val total = ranks.vertices.map(_._2._1).sum()
    val n = ranks.vertices.count()
    (ranks.vertices.mapValues(r => r._1 * n / total), iterations)
  }

  def seconds[T](body: => T): (T, Double) = {
    val t0 = System.nanoTime(); val r = body; (r, (System.nanoTime() - t0) / 1e9)
  }

  def run(spark: SparkSession): Unit = {
    import spark.implicits._
    val sc = spark.sparkContext
    val v = spark.read.parquet(s"$Out/model/vertices/").cache()
    val e = spark.read.parquet(s"$Out/model/edges/").cache()

    // VertexId (Long) unique et stable : rang de l'identifiant dans l'ordre alphabétique
    val ids: RDD[(String, VertexId)] = v.select("id").as[String].rdd.sortBy(identity).zipWithIndex().cache()
    val idDf = ids.toDF("id", "vertex_id").join(v.select("id", "type", "hospital_group"), "id").cache()
    require(idDf.select("vertex_id").distinct().count() == v.count(), "VertexId non uniques")
    idDf.repartition(1).write.mode("overwrite").partitionBy("hospital_group").parquet(s"$Out/graphx/vertex_ids/")

    val numbered = e.join(idDf.select($"id".as("src"), $"vertex_id".as("s")), "src")
      .join(idDf.select($"id".as("dst"), $"vertex_id".as("d"), $"hospital_group".as("dst_group")), "dst").cache()
    val full = Graph(ids.map(_.swap), numbered.select("s", "d", "relationship").as[(Long, Long, String)].rdd
      .map { case (s, d, r) => Edge(s, d, r) }).cache()
    println(s"GRAPHX graphe complet : ${full.numVertices} sommets, ${full.numEdges} aretes")
    val top = full.degrees.join(ids.map(_.swap)).map { case (_, (d, id)) => (d, id) }.top(3)
    println("GRAPHX plus grands degres du graphe complet : " + top.mkString(", "))

    val transfers = numbered.filter($"relationship" === "TRANSFERRED_TO")
      .select($"s", $"d", $"hospital_group", $"dst_group").as[(Long, Long, String, String)].rdd.coalesce(Parts).cache()
    val facilities = idDf.filter($"type" === "FACILITY")
      .select($"vertex_id", $"id", $"hospital_group").as[(Long, String, String)].rdd.coalesce(Parts).cache()
    transfers.count(); facilities.count()

    // Réseau entier : PageRank tenant compte aussi des transferts entre groupes
    val networkEdges = transfers.map { case (s, d, _, _) => ((s, d), 1.0) }.reduceByKey(_ + _)
      .map { case ((s, d), w) => Edge(s, d, w) }
    val networkRank = weightedPageRank(Graph(facilities.map(f => (f._1, f._2)), networkEdges).cache())._1
      .toDF("vertex_id", "pagerank_reseau")

    val perGroup = facilities.map(_._3).distinct().collect().sorted.map { group =>
      val gv = facilities.filter(_._3 == group).map(f => (f._1, f._2)).cache()
      // Multigraphe (une arête par transfert) et graphe pondéré (poids = nombre de transferts)
      val multiEdges = transfers.filter(t => t._3 == group && t._4 == group).map(t => Edge(t._1, t._2, 1.0)).cache()
      val multi = Graph(gv, multiEdges).cache()
      val weighted = Graph(gv, multiEdges.map(x => ((x.srcId, x.dstId), x.attr)).reduceByKey(_ + _)
        .map { case ((s, d), w) => Edge(s, d, w) }).cache()
      multi.vertices.count(); multi.edges.count(); weighted.vertices.count(); weighted.edges.count()

      val (_, tDeg) = seconds { multi.inDegrees.collect(); multi.outDegrees.collect() }
      val (cc, tCc) = seconds { val c = weighted.connectedComponents().vertices.cache(); c.count(); c }
      val ((pr, iterations), tPr) = seconds { val (p, i) = weightedPageRank(weighted); p.cache(); p.count(); (p, i) }
      // Contrôle : le pageRank natif ignore les poids, mais sur le multigraphe il doit donner le même résultat
      val gap = pr.join(multi.staticPageRank(iterations, Reset).vertices).map { case (_, (a, b)) => math.abs(a - b) }.max()
      println(f"GRAPHX $group : ${multi.numEdges} transferts, ${weighted.numEdges} liens, " +
        f"${cc.map(_._2).distinct().count()} composante(s), ecart max avec pageRank natif $gap%.1e, " +
        f"$iterations iterations, temps (s) degres $tDeg%.2f composantes $tCc%.2f pagerank $tPr%.2f")

      gv.toDF("vertex_id", "id")
        .join(multi.inDegrees.toDF("vertex_id", "in_degree"), Seq("vertex_id"), "left")
        .join(multi.outDegrees.toDF("vertex_id", "out_degree"), Seq("vertex_id"), "left")
        .join(multi.degrees.toDF("vertex_id", "degree"), Seq("vertex_id"), "left")
        .na.fill(0)
        .join(weighted.inDegrees.toDF("vertex_id", "nb_origines"), Seq("vertex_id"), "left").na.fill(0)
        .join(cc.toDF("vertex_id", "component_id"), "vertex_id")
        .join(pr.toDF("vertex_id", "pagerank"), "vertex_id")
        .withColumn("hospital_group", lit(group))
    }.reduce(_ unionByName _)

    val result = perGroup.join(networkRank, "vertex_id")
      .join(idDf.select($"vertex_id".as("component_id"), $"id".as("composante")), "component_id").cache()
    result.repartition(1).write.mode("overwrite").partitionBy("hospital_group").parquet(s"$Out/graphx/facility_metrics/")
    result.select("hospital_group", "id", "in_degree", "out_degree", "degree", "pagerank", "pagerank_reseau", "composante")
      .orderBy($"hospital_group", $"pagerank".desc).show(40, false)
    println("GRAPHX TERMINE")
  }
}

spark.sparkContext.setLogLevel("ERROR")
try { TransferGraph.run(spark); System.exit(0) } catch { case t: Throwable => t.printStackTrace(); System.exit(1) }

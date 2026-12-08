// =====================================================================
// Partie 6 (2/2) : analyse GraphX (Scala / RDD)
// Projet UrgenceNet.ma - Ecosysteme Big Data 2
// Entree  : s3a://lake/gold/graph_analysis/graph_tables/{vertices,edges}
// Sorties : s3a://lake/gold/graph_analysis/graphx_metrics
//           s3a://lake/gold/graph_analysis/graphx_degrees_multigraph
// =====================================================================
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import spark.implicits._

type VA = (String, String, String, String)   // (id, type, hospital_group, facility_type)

def time[R](label: String)(block: => R): R = {
  val t0 = System.nanoTime()
  val r = block
  println(f"[TEMPS] $label : ${(System.nanoTime() - t0) / 1e9}%.2f s")
  r
}

val base = "s3a://lake/gold/graph_analysis/graph_tables/"
val out  = "s3a://lake/gold/graph_analysis/"
val vdf  = spark.read.parquet(base + "vertices")
val edf  = spark.read.parquet(base + "edges")
println(s"Spark ${spark.version} | Scala ${scala.util.Properties.versionString}")

// ---- 1. Identifiant numerique unique (Long) pour chaque sommet
val idMap = (vdf.select("id").distinct().orderBy("id").rdd
  .map(_.getString(0)).zipWithIndex().toDF("id", "vid"))

val verticesRDD: RDD[(VertexId, VA)] = (vdf.join(idMap, "id")
  .select("vid", "id", "type", "hospital_group", "facility_type").rdd
  .map(r => (r.getLong(0), (r.getString(1), r.getString(2), r.getString(3), r.getString(4)))))

val sMap = idMap.withColumnRenamed("id", "src").withColumnRenamed("vid", "svid")
val dMap = idMap.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dvid")
val edgesRDD: RDD[Edge[String]] = (edf.join(sMap, "src").join(dMap, "dst")
  .select("svid", "dvid", "relationship").rdd
  .map(r => Edge(r.getLong(0), r.getLong(1), r.getString(2))))

val graph = Graph(verticesRDD, edgesRDD)
println(s"Graphe complet : ${graph.numVertices} sommets, ${graph.numEdges} aretes")

// ---- 2. Graphe des transferts etablissement -> etablissement (poids = nb de transferts)
val facV = graph.vertices.filter { case (_, a) => a._2 == "FACILITY" }
val trMulti = graph.edges.filter(_.attr == "TRANSFERRED_TO")
val trW = (trMulti.map(e => ((e.srcId, e.dstId), 1.0)).reduceByKey(_ + _)
  .map { case ((s, d), w) => Edge(s, d, w) })
val tg: Graph[VA, Double] = Graph(facV, trW)
println(s"Graphe des transferts : ${tg.numVertices} etablissements, ${tg.numEdges} paires src->dst")

// ---- 3. PageRank PONDERE (le pageRank natif de GraphX ignore les poids)
def weightedPageRank(g: Graph[VA, Double], iters: Int = 20, d: Double = 0.85): VertexRDD[Double] = {
  val outW = g.aggregateMessages[Double](t => t.sendToSrc(t.attr), _ + _)
  var rg: Graph[(Double, Double), Double] =
    g.outerJoinVertices(outW)((_, _, w) => (w.getOrElse(0.0), 1.0))
  for (_ <- 1 to iters) {
    val contrib = rg.aggregateMessages[Double](
      t => if (t.srcAttr._1 > 0.0) t.sendToDst(t.srcAttr._2 * t.attr / t.srcAttr._1),
      _ + _)
    rg = rg.outerJoinVertices(contrib)((_, old, c) => (old._1, (1.0 - d) + d * c.getOrElse(0.0)))
  }
  rg.vertices.mapValues(v => v._2)
}

// ---- 4. Metriques par groupe hospitalier (transferts INTERNES au groupe)
def metricsFor(grp: String): DataFrame = {
  val sg   = tg.subgraph(vpred = (_, a) => a._3 == grp)
  val inD  = sg.inDegrees.toDF("vid", "in_deg")
  val outD = sg.outDegrees.toDF("vid", "out_deg")
  val comp = sg.connectedComponents().vertices.toDF("vid", "component")
  val prw  = weightedPageRank(sg).toDF("vid", "pagerank_pondere")
  val prn  = sg.pageRank(0.0001).vertices.toDF("vid", "pagerank_natif")
  val bs   = sg.vertices.map { case (vid, a) => (vid, a._1, a._3, a._4) }
    .toDF("vid", "id", "hospital_group", "facility_type")
  (bs.join(comp, "vid").join(prw, "vid").join(prn, "vid")
    .join(inD, Seq("vid"), "left").join(outD, Seq("vid"), "left")
    .na.fill(0, Seq("in_deg", "out_deg"))
    .withColumn("degree", col("in_deg") + col("out_deg")))
}

val groups = (vdf.filter($"type" === "FACILITY").select("hospital_group").distinct()
  .collect().map(_.getString(0)).filter(_ != null).sorted)
println("Groupes hospitaliers : " + groups.mkString(", "))

val metrics = time("GraphX : degrees + connectedComponents + pageRank, par groupe") {
  val m = groups.map(metricsFor).reduce(_ union _).cache()
  m.count()
  m
}

println("=== Metriques par etablissement (top 15 par PageRank pondere) ===")
(metrics.orderBy(col("pagerank_pondere").desc)
  .select(col("hospital_group"), col("id"), col("facility_type"), col("in_deg"), col("out_deg"),
          col("degree"), col("component"),
          round(col("pagerank_pondere"), 4).as("pr_pondere"),
          round(col("pagerank_natif"), 4).as("pr_natif"))
  .show(15, false))

println("=== Composantes connexes par groupe ===")
metrics.groupBy("hospital_group", "component").count().orderBy("hospital_group", "component").show(50, false)

metrics.write.mode("overwrite").partitionBy("hospital_group").parquet(out + "graphx_metrics")

// ---- 5. Degres du MULTIGRAPHE (1 arete / transfert) : comparables a GraphFrames
val mg = Graph(facV, trMulti)
val mgDeg = time("GraphX : degrees sur le multigraphe des transferts") {
  val d = (facV.map { case (vid, a) => (vid, a._1) }.toDF("vid", "id")
    .join(mg.inDegrees.toDF("vid", "in_deg"), Seq("vid"), "left")
    .join(mg.outDegrees.toDF("vid", "out_deg"), Seq("vid"), "left")
    .na.fill(0)).cache()
  d.count()
  d
}
mgDeg.orderBy((col("in_deg") + col("out_deg")).desc).show(10, false)
mgDeg.write.mode("overwrite").parquet(out + "graphx_degrees_multigraph")

println("Export GraphX OK : " + out)
sys.exit(0)
# ParrotDB

Liang Zhang, Noura Alghamdi, Mohamed Y. Eltabakh, Elke A. Rundensteiner. Parrot: Pattern-Based Correlation Exploitation in Big Partitioned Data Series Data. [Submit to VLDB]

### Abstract

Data series similarity search is a basic building block operation essential for analytics from clustering to KNN mining. To speedup this important operation, the prevalent approach$-$under which all existing techniques fall$-$is to construct indexes directly on the data series objects. Although intuitive, these techniques suffer from very high time and storage costs due to the inherent complexity of indexing these high dimensional data series objects.

In this work, we instead investigate a new promising approach that leverages a critical property of data series distributed systems,  namely,  the presence of correlations between the high-dimensional data series objects and the often simple partitioning attributes. 
We propose the PARROT infrastructure for first discovering and then exploiting promising correlations to be indexed at a coarse-grain level as PARROTindex.
This enables PARROT to support efficient similarity search without the need for constructing  expensive primary indexes on the high-dimensional raw data series objects. PARROT addresses several critical challenges including the high dimensionality of the data, softness (uncertainty) of correlation, correlation granularity, 
and the lack of a proper measure for assessing  correlation strength in the big data series context. Within each partition, similar data series are grouped as  PARROT patterns P-patterns); elevating the  granularity  from the expensive tuple-level to the more efficient group-level processing.This pattern-based mechanism significantly reduces the size of PARROT index by  avoiding to store overwhelmingly redundant information. To handle correlation softness, the concepts of significant and exception P-patterns are introduced, and  strategies for exception handling are designed. Another innovation is the new entropy-based measure for assessing the correlations' strength and judging their potential effectiveness. The PARROT query processor implements an effective kNN similarity search strategy leveraging the  PARROT index.
    
PARROT prototype is implemented on  Apache Spark. Extensive experiments on real and synthetic datasets demonstrate that PARROT has much lower construction costs, smaller storage size, and supports similarity queries with good performance and accuracy compared to alternate state-of-the-art solutions. 

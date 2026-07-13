"""Neo4j sync native bindings -- Cypher, identical to the async adapter.

The Bolt protocol does not care about the client's sync vs async
disposition; the Cypher strings are exactly what
``adapters/neo4j/neo4j_async/queries.py`` ships. Sharing the strings
makes the sync-vs-async driver comparison a direct apples-to-apples
measurement: only the client surface differs.
"""

from graphonauts.base.queries import NativeQuery

QUERIES: dict[str, NativeQuery] = {
    "Q-S1": NativeQuery(
        canonical_id="Q-S1",
        query=(
            "MATCH (p:Person {id: $person_id}) "
            "RETURN p.id AS id, p.firstName AS first_name, p.lastName AS last_name, "
            "toString(p.birthday) AS birthday, p.creationDate.epochMillis AS creation_date"
        ),
    ),
    "Q-S2": NativeQuery(
        canonical_id="Q-S2",
        query=(
            "MATCH (p:Person {firstName: $first_name}) "
            "RETURN p.id AS id, p.firstName AS first_name, p.lastName AS last_name"
        ),
    ),
    "Q-S3": NativeQuery(
        canonical_id="Q-S3",
        query=(
            "MATCH (p:Post) "
            "WHERE p.creationDate >= datetime($start_date) "
            "AND p.creationDate < datetime($end_date) "
            "RETURN p.id AS id, p.creationDate.epochMillis AS creation_date, p.content AS content"
        ),
    ),
    "Q-S4": NativeQuery(
        canonical_id="Q-S4",
        query=(
            "MATCH (p:Person) WHERE p.locationIP STARTS WITH $ip_prefix RETURN p.id AS id, p.locationIP AS location_ip"
        ),
    ),
    "Q-S5": NativeQuery(
        canonical_id="Q-S5",
        query=(
            "MATCH (p:Person) RETURN p.id AS id, p.creationDate.epochMillis AS creation_date "
            "ORDER BY p.creationDate DESC SKIP $offset LIMIT $limit"
        ),
    ),
    "Q-S6": NativeQuery(
        canonical_id="Q-S6",
        query=(
            "MATCH (p:Person) "
            "WHERE ANY(e IN p.email WHERE e STARTS WITH $email_prefix) "
            "RETURN p.id AS id, "
            "[e IN p.email WHERE e STARTS WITH $email_prefix][0] AS email"
        ),
    ),
    "Q-M1": NativeQuery(
        canonical_id="Q-M1",
        query=(
            "MATCH (p:Person) RETURN p.id AS id, p.creationDate.epochMillis AS creation_date "
            "ORDER BY p.creationDate DESC LIMIT $limit"
        ),
    ),
    "Q-M2": NativeQuery(
        canonical_id="Q-M2",
        query=("MATCH (p:Person) RETURN p.id AS id, p.firstName AS first_name ORDER BY p.firstName LIMIT $limit"),
    ),
    "Q-M3": NativeQuery(
        canonical_id="Q-M3",
        query="MATCH (p:Person) RETURN DISTINCT p.browserUsed AS browser_used",
    ),
    "Q-A1": NativeQuery(
        canonical_id="Q-A1",
        query="MATCH (p:Person) RETURN COUNT(p) AS count",
    ),
    "Q-A2": NativeQuery(
        canonical_id="Q-A2",
        query="MATCH (p:Person) RETURN MAX(p.creationDate).epochMillis AS max_creation_date",
    ),
    "Q-A3": NativeQuery(
        canonical_id="Q-A3",
        query=(
            "MATCH (p:Person)-[:IS_LOCATED_IN]->(:Place)-[:IS_PART_OF]->(country:Place) "
            "RETURN country.name AS country_name, COUNT(p) AS person_count"
        ),
    ),
    "Q-A4": NativeQuery(
        canonical_id="Q-A4",
        query=(
            "MATCH (post:Post)-[:HAS_CREATOR]->(p:Person) "
            "WHERE post.creationDate >= datetime($start_date) "
            "AND post.creationDate <= datetime($end_date) "
            "RETURN p.id AS person_id, COUNT(post) AS post_count "
            "ORDER BY post_count DESC LIMIT $limit"
        ),
    ),
    "Q-T1": NativeQuery(
        canonical_id="Q-T1",
        query=(
            "MATCH (a:Person {id: $person_a_id})-[:KNOWS]->(na:Person) "
            "WITH collect(na) AS neighborsA "
            "MATCH (b:Person {id: $person_b_id})-[:KNOWS]->(nb:Person) "
            "WITH neighborsA, collect(nb) AS neighborsB "
            "WITH apoc.coll.intersection(neighborsA, neighborsB) AS common "
            "UNWIND common AS n "
            "RETURN n.id AS id, n.firstName AS first_name, n.lastName AS last_name"
        ),
    ),
    "Q-G1": NativeQuery(
        canonical_id="Q-G1",
        query=(
            "MATCH (:Person {id: $person_id})-[:KNOWS]->(f:Person)<-[:HAS_CREATOR]-(m) "
            "RETURN f.id AS friend_id, m.id AS content_id, m.content AS content "
            "ORDER BY m.creationDate DESC, m.id DESC "
            "LIMIT $limit"
        ),
    ),
    "Q-G2": NativeQuery(
        canonical_id="Q-G2",
        query=(
            "MATCH (p:Person {id: $person_id})-[:KNOWS*1..2]->(friend:Person) "
            "WHERE friend.id <> $person_id "
            "WITH DISTINCT friend "
            "MATCH (forum:Forum)-[m:HAS_MEMBER]->(friend) "
            "WHERE m.joinDate > datetime($join_date) "
            "OPTIONAL MATCH (forum)-[:CONTAINER_OF]->(post:Post)-[:HAS_CREATOR]->(friend) "
            "RETURN forum.id AS forum_id, forum.title AS forum_title, count(post) AS post_count "
            "ORDER BY post_count DESC, forum_id ASC"
        ),
    ),
    "Q-G3": NativeQuery(
        canonical_id="Q-G3",
        query=(
            "MATCH path = shortestPath("
            "(a:Person {id: $source_id})-[:KNOWS*..10]->(b:Person {id: $target_id})"
            ") "
            "RETURN length(path) AS path_length, "
            "[n IN nodes(path)[1..-1] | n.id] AS intermediate_ids"
        ),
    ),
    "Q-G4": NativeQuery(
        canonical_id="Q-G4",
        query=(
            "MATCH (p1:Person {id: $person_id})-[:KNOWS]->(:Person)-[:KNOWS]->(p3:Person), "
            "(p1)-[:HAS_INTEREST]->(t:Tag)<-[:HAS_INTEREST]-(p3) "
            "WHERE p3.id <> $person_id "
            "RETURN DISTINCT p3.id AS id, p3.firstName AS first_name, "
            "p3.lastName AS last_name, t.name AS shared_tag"
        ),
    ),
    "Q-G5": NativeQuery(
        canonical_id="Q-G5",
        query=(
            "MATCH path = (start:Place {id: $place_id})-[:IS_PART_OF*0..10]->(a:Place) "
            "RETURN a.id AS id, a.name AS name, a.type AS type, length(path) AS depth "
            "ORDER BY depth"
        ),
    ),
    "Q-G6": NativeQuery(
        canonical_id="Q-G6",
        query=(
            "MATCH (f:Forum) "
            "OPTIONAL MATCH (f)-[:HAS_MEMBER]->(p:Person) "
            "RETURN f.id AS id, f.title AS title, count(p) AS member_count "
            "ORDER BY member_count DESC"
        ),
    ),
    "Q-A5": NativeQuery(
        canonical_id="Q-A5",
        query=(
            "MATCH (f:Forum)-[:HAS_MEMBER]->(p:Person) "
            "RETURN f.id AS id, f.title AS title, count(p) AS member_count "
            "ORDER BY member_count DESC, id ASC "
            "LIMIT $limit"
        ),
    ),
    "Q-A6": NativeQuery(
        canonical_id="Q-A6",
        query=(
            "MATCH (m)-[:HAS_TAG]->(t:Tag) "
            "WHERE m:Post OR m:Comment "
            "RETURN t.id AS id, t.name AS name, count(m) AS usage_count "
            "ORDER BY usage_count DESC, id ASC "
            "LIMIT $limit"
        ),
    ),
    "Q-A7": NativeQuery(
        canonical_id="Q-A7",
        query=(
            "MATCH (p:Person)-[:KNOWS]->(friend:Person) "
            "WITH p, count(friend) AS friend_count "
            "WHERE friend_count > $threshold "
            "RETURN p.id AS id, p.firstName AS first_name, p.lastName AS last_name, friend_count "
            "ORDER BY friend_count DESC"
        ),
    ),
    "Q-T2": NativeQuery(
        canonical_id="Q-T2",
        query=(
            "MATCH (f:Forum {id: $forum_id})-[:CONTAINER_OF]->(po:Post)-[:HAS_CREATOR]->(p:Person) "
            "RETURN DISTINCT p.id AS id, p.firstName AS first_name, p.lastName AS last_name "
            "UNION "
            "MATCH (f:Forum {id: $forum_id})-[:CONTAINER_OF]->(po:Post)<-[:LIKES]-(p:Person) "
            "RETURN DISTINCT p.id AS id, p.firstName AS first_name, p.lastName AS last_name"
        ),
    ),
    "Q-T3": NativeQuery(
        canonical_id="Q-T3",
        query=(
            "MATCH (p:Person) "
            "WHERE NOT (p)-[:KNOWS]->(:Person) "
            "RETURN p.id AS id, p.firstName AS first_name, p.lastName AS last_name"
        ),
    ),
    "Q-G7": NativeQuery(
        canonical_id="Q-G7",
        query=(
            "MATCH (p1:Person {id: $person_id})-[k:KNOWS]->(p2:Person) "
            "RETURN p2.id AS id, p2.firstName AS first_name, p2.lastName AS last_name, "
            "k.creationDate.epochMillis AS friendship_date"
        ),
    ),
    "Q-G8": NativeQuery(
        canonical_id="Q-G8",
        query=(
            "MATCH (p:Person)<-[:HAS_CREATOR]-(po:Post)-[:HAS_TAG]->(t:Tag) "
            "WHERE po.creationDate >= datetime($start_date) "
            "AND po.creationDate < datetime($end_date) "
            "RETURN po.id AS id, po.content AS content, p.firstName AS first_name, "
            "p.lastName AS last_name, t.name AS name"
        ),
    ),
    "Q-G9": NativeQuery(
        canonical_id="Q-G9",
        query=(
            "MATCH (c:Comment)-[:REPLY_OF]->(:Post {id: $post_id}), "
            "(c)-[:HAS_CREATOR]->(p:Person) "
            "RETURN c.id AS comment_id, c.content AS content, "
            "c.creationDate.epochMillis AS creation_date, p.firstName AS first_name, p.lastName AS last_name "
            "ORDER BY c.creationDate DESC"
        ),
    ),
}

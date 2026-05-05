require('dotenv').config();
const express = require('express');
const neo4j = require('neo4j-driver');
const cors = require('cors');
const multer = require('multer');
const csv = require('csv-parser');
const fs = require('fs');
const path = require('path');
 
const app = express();
app.use(cors());
app.use(express.json());
 
const upload = multer({ dest: 'uploads/' });
 
// ─── NEO4J CONNECTION ────────────────────────────────────────────────────────
const driver = neo4j.driver(
  'neo4j+s://5c314b92.databases.neo4j.io',
  neo4j.auth.basic('5c314b92', 'mW0orK04dWe0tBl1DwGblq37dMby2juKNf26dg_sGY8'),
  { disableLosslessIntegers: true }
);
 
const session = () => driver.session();
 
// ─── HELPERS ─────────────────────────────────────────────────────────────────
const run = async (query, params = {}) => {
  const s = session();
  try {
    const result = await s.run(query, params);
    return result.records;
  } finally {
    await s.close();
  }
};
 
const toObj = (record, key) => {
  const node = record.get(key);
  return { ...node.properties, labels: node.labels };
};
 
// ═══════════════════════════════════════════════════════════════════════════════
// NODES – CREATE
// ═══════════════════════════════════════════════════════════════════════════════
 
// CREATE node with 1 label
app.post('/nodes/:label', async (req, res) => {
  try {
    const { label } = req.params;
    const props = req.body;
    const records = await run(
      `CREATE (n:${label} $props) RETURN n`,
      { props }
    );
    res.json(toObj(records[0], 'n'));
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// CREATE node with 2+ labels
app.post('/nodes/multi-label', async (req, res) => {
  try {
    const { labels, props } = req.body; // labels: ["User","Admin"]
    const labelStr = labels.join(':');
    const records = await run(
      `CREATE (n:${labelStr} $props) RETURN n`,
      { props }
    );
    res.json(toObj(records[0], 'n'));
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// ═══════════════════════════════════════════════════════════════════════════════
// NODES – READ / FILTER / AGGREGATE
// ═══════════════════════════════════════════════════════════════════════════════
 
// Get one node by id and label
app.get('/nodes/:label/:id', async (req, res) => {
  try {
    const { label, id } = req.params;
    const idField = `${label.toLowerCase()}_id`;
    const records = await run(
      `MATCH (n:${label} {${idField}: $id}) RETURN n`,
      { id }
    );
    if (!records.length) return res.status(404).json({ error: 'Not found' });
    res.json(toObj(records[0], 'n'));
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// Get many nodes with optional filters  ?prop=val&limit=25&skip=0
app.get('/nodes/:label', async (req, res) => {
  try {
    const { label } = req.params;
    const { limit = 25, skip = 0, ...filters } = req.query;
    let where = '';
    const params = { limit: neo4j.int(+limit), skip: neo4j.int(+skip) };
    if (Object.keys(filters).length) {
      const conditions = Object.entries(filters)
        .map(([k, v], i) => { params[`p${i}`] = v; return `n.${k} = $p${i}`; })
        .join(' AND ');
      where = `WHERE ${conditions}`;
    }
    const records = await run(
      `MATCH (n:${label}) ${where} RETURN n SKIP $skip LIMIT $limit`,
      params
    );
    res.json(records.map(r => toObj(r, 'n')));
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// Aggregate: count, avg, sum on a property
app.get('/aggregate/:label', async (req, res) => {
  try {
    const { label } = req.params;
    const { prop = 'likes_count', fn = 'count' } = req.query;
    const agg = ['count','avg','sum','min','max'].includes(fn) ? fn : 'count';
    const col = agg === 'count' ? 'n' : `n.${prop}`;
    const records = await run(
      `MATCH (n:${label}) RETURN ${agg}(${col}) AS result`
    );
    res.json({ result: records[0].get('result') });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// ═══════════════════════════════════════════════════════════════════════════════
// NODES – UPDATE PROPERTIES
// ═══════════════════════════════════════════════════════════════════════════════
 
// Add/update props on 1 node
app.patch('/nodes/:label/:id', async (req, res) => {
  try {
    const { label, id } = req.params;
    const idField = `${label.toLowerCase()}_id`;
    const props = req.body;
    const sets = Object.keys(props).map(k => `n.${k} = $props.${k}`).join(', ');
    const records = await run(
      `MATCH (n:${label} {${idField}: $id}) SET ${sets} RETURN n`,
      { id, props }
    );
    if (!records.length) return res.status(404).json({ error: 'Not found' });
    res.json(toObj(records[0], 'n'));
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// Add/update props on MANY nodes matching filter
app.patch('/nodes/:label', async (req, res) => {
  try {
    const { label } = req.params;
    const { filter, props } = req.body; // filter: {key,value}  props: {k:v}
    const sets = Object.keys(props).map(k => `n.${k} = $props.${k}`).join(', ');
    const records = await run(
      `MATCH (n:${label}) WHERE n[$fk] = $fv SET ${sets} RETURN count(n) AS updated`,
      { fk: filter.key, fv: filter.value, props }
    );
    res.json({ updated: records[0].get('updated') });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// Remove props from 1 node
app.delete('/nodes/:label/:id/props', async (req, res) => {
  try {
    const { label, id } = req.params;
    const idField = `${label.toLowerCase()}_id`;
    const { keys } = req.body; // keys: ["prop1","prop2"]
    const removes = keys.map(k => `n.${k}`).join(', ');
    const records = await run(
      `MATCH (n:${label} {${idField}: $id}) REMOVE ${removes} RETURN n`,
      { id }
    );
    if (!records.length) return res.status(404).json({ error: 'Not found' });
    res.json(toObj(records[0], 'n'));
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// Remove props from MANY nodes
app.delete('/nodes/:label/props/bulk', async (req, res) => {
  try {
    const { label } = req.params;
    const { filter, keys } = req.body;
    const removes = keys.map(k => `n.${k}`).join(', ');
    const records = await run(
      `MATCH (n:${label}) WHERE n[$fk] = $fv REMOVE ${removes} RETURN count(n) AS updated`,
      { fk: filter.key, fv: filter.value }
    );
    res.json({ updated: records[0].get('updated') });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// ═══════════════════════════════════════════════════════════════════════════════
// NODES – DELETE
// ═══════════════════════════════════════════════════════════════════════════════
 
// Delete 1 node (detach)
app.delete('/nodes/:label/:id', async (req, res) => {
  try {
    const { label, id } = req.params;
    const idField = `${label.toLowerCase()}_id`;
    await run(
      `MATCH (n:${label} {${idField}: $id}) DETACH DELETE n`,
      { id }
    );
    res.json({ deleted: true });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// Delete MANY nodes matching filter
app.delete('/nodes/:label', async (req, res) => {
  try {
    const { label } = req.params;
    const { filter } = req.body;
    const records = await run(
      `MATCH (n:${label}) WHERE n[$fk] = $fv DETACH DELETE n RETURN count(n) AS deleted`,
      { fk: filter.key, fv: filter.value }
    );
    res.json({ deleted: true });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// ═══════════════════════════════════════════════════════════════════════════════
// RELATIONSHIPS – CREATE
// ═══════════════════════════════════════════════════════════════════════════════
 
// Create relationship with props between 2 existing nodes
app.post('/relationships', async (req, res) => {
  try {
    const { fromLabel, fromId, toLabel, toId, type, props } = req.body;
    const fromIdField = `${fromLabel.toLowerCase()}_id`;
    const toIdField = `${toLabel.toLowerCase()}_id`;
    const records = await run(
      `MATCH (a:${fromLabel} {${fromIdField}: $fromId}), (b:${toLabel} {${toIdField}: $toId})
       CREATE (a)-[r:${type} $props]->(b)
       RETURN r`,
      { fromId, toId, props }
    );
    res.json({ ...records[0].get('r').properties, type });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// ═══════════════════════════════════════════════════════════════════════════════
// RELATIONSHIPS – UPDATE PROPERTIES
// ═══════════════════════════════════════════════════════════════════════════════
 
// Add/update props on 1 relationship
app.patch('/relationships/single', async (req, res) => {
  try {
    const { fromLabel, fromId, toLabel, toId, type, props } = req.body;
    const fromIdField = `${fromLabel.toLowerCase()}_id`;
    const toIdField = `${toLabel.toLowerCase()}_id`;
    const sets = Object.keys(props).map(k => `r.${k} = $props.${k}`).join(', ');
    const records = await run(
      `MATCH (a:${fromLabel} {${fromIdField}: $fromId})-[r:${type}]->(b:${toLabel} {${toIdField}: $toId})
       SET ${sets} RETURN r`,
      { fromId, toId, props }
    );
    res.json({ ...records[0]?.get('r').properties, type });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// Add/update props on MANY relationships of a type
app.patch('/relationships/bulk', async (req, res) => {
  try {
    const { type, filter, props } = req.body;
    const sets = Object.keys(props).map(k => `r.${k} = $props.${k}`).join(', ');
    const records = await run(
      `MATCH ()-[r:${type}]->() WHERE r[$fk] = $fv SET ${sets} RETURN count(r) AS updated`,
      { fk: filter.key, fv: filter.value, props }
    );
    res.json({ updated: records[0].get('updated') });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// Remove props from 1 relationship
app.delete('/relationships/single/props', async (req, res) => {
  try {
    const { fromLabel, fromId, toLabel, toId, type, keys } = req.body;
    const fromIdField = `${fromLabel.toLowerCase()}_id`;
    const toIdField = `${toLabel.toLowerCase()}_id`;
    const removes = keys.map(k => `r.${k}`).join(', ');
    const records = await run(
      `MATCH (a:${fromLabel} {${fromIdField}: $fromId})-[r:${type}]->(b:${toLabel} {${toIdField}: $toId})
       REMOVE ${removes} RETURN r`,
      { fromId, toId }
    );
    res.json({ ...records[0]?.get('r').properties });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// Remove props from MANY relationships
app.delete('/relationships/bulk/props', async (req, res) => {
  try {
    const { type, filter, keys } = req.body;
    const removes = keys.map(k => `r.${k}`).join(', ');
    const records = await run(
      `MATCH ()-[r:${type}]->() WHERE r[$fk] = $fv REMOVE ${removes} RETURN count(r) AS updated`,
      { fk: filter.key, fv: filter.value }
    );
    res.json({ updated: records[0].get('updated') });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// ═══════════════════════════════════════════════════════════════════════════════
// RELATIONSHIPS – DELETE
// ═══════════════════════════════════════════════════════════════════════════════
 
// Delete 1 relationship
app.delete('/relationships/single', async (req, res) => {
  try {
    const { fromLabel, fromId, toLabel, toId, type } = req.body;
    const fromIdField = `${fromLabel.toLowerCase()}_id`;
    const toIdField = `${toLabel.toLowerCase()}_id`;
    await run(
      `MATCH (a:${fromLabel} {${fromIdField}: $fromId})-[r:${type}]->(b:${toLabel} {${toIdField}: $toId})
       DELETE r`,
      { fromId, toId }
    );
    res.json({ deleted: true });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// Delete MANY relationships
app.delete('/relationships/bulk', async (req, res) => {
  try {
    const { type, filter } = req.body;
    await run(
      `MATCH ()-[r:${type}]->() WHERE r[$fk] = $fv DELETE r`,
      { fk: filter.key, fv: filter.value }
    );
    res.json({ deleted: true });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// ═══════════════════════════════════════════════════════════════════════════════
// CSV LOAD
// ═══════════════════════════════════════════════════════════════════════════════
 
app.post('/import/csv/:label', upload.single('file'), async (req, res) => {
  try {
    const { label } = req.params;
    const rows = [];
    fs.createReadStream(req.file.path)
      .pipe(csv())
      .on('data', row => rows.push(row))
      .on('end', async () => {
        fs.unlinkSync(req.file.path);
        const s = session();
        const tx = s.beginTransaction();
        try {
          for (const row of rows) {
            // Cast types: booleans, numbers
            const props = {};
            for (const [k, v] of Object.entries(row)) {
              if (v === 'true') props[k] = true;
              else if (v === 'false') props[k] = false;
              else if (!isNaN(v) && v !== '') props[k] = +v;
              else props[k] = v;
            }
            await tx.run(`MERGE (n:${label} {${label.toLowerCase()}_id: $id}) SET n += $props`,
              { id: props[`${label.toLowerCase()}_id`] || props.id, props });
          }
          await tx.commit();
          res.json({ imported: rows.length });
        } catch (e) {
          await tx.rollback();
          throw e;
        } finally {
          await s.close();
        }
      });
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// ═══════════════════════════════════════════════════════════════════════════════
// CUSTOM CYPHER QUERIES (Presentation queries)
// ═══════════════════════════════════════════════════════════════════════════════
 
app.post('/cypher', async (req, res) => {
  try {
    const { query, params = {} } = req.body;
    const records = await run(query, params);
    const result = records.map(r => {
      const obj = {};
      r.keys.forEach(k => {
        const val = r.get(k);
        if (val && val.properties) obj[k] = { ...val.properties, labels: val.labels };
        else obj[k] = val;
      });
      return obj;
    });
    res.json(result);
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// ═══════════════════════════════════════════════════════════════════════════════
// PREDEFINED CYPHER QUERIES (for presentation – each member does 2)
// ═══════════════════════════════════════════════════════════════════════════════
 
const SAVED_QUERIES = {
  // Query 1 – Marcos: Top 5 most liked posts
  topLikedPosts: `
    MATCH (u:User)-[:POSTS]->(p:Post)
    RETURN u.name AS author, p.content AS content, p.likes_count AS likes
    ORDER BY p.likes_count DESC LIMIT 5`,
 
  // Query 2 – Marcos: Users with most followers
  mostFollowed: `
    MATCH (follower:User)-[:FOLLOWS]->(u:User)
    RETURN u.name AS user, count(follower) AS followers
    ORDER BY followers DESC LIMIT 10`,
 
  // Query 3 – Roberto: Posts per topic (aggregation)
  postsPerTopic: `
    MATCH (p:Post)-[:BELONGS_TO]->(t:Topic)
    RETURN t.name AS topic, count(p) AS total_posts, avg(p.likes_count) AS avg_likes
    ORDER BY total_posts DESC`,
 
  // Query 4 – Roberto: Groups with most members
  groupMembership: `
    MATCH (u:User)-[:MEMBER_OF]->(g:Group)
    RETURN g.name AS group, count(u) AS members, g.isPrivate AS isPrivate
    ORDER BY members DESC LIMIT 10`,
 
  // Query 5 – Recommendation: users who share topics with a given user
  recommendUsers: `
    MATCH (me:User {user_id: $userId})-[:INTERESTED_IN]->(t:Topic)<-[:INTERESTED_IN]-(other:User)
    WHERE me <> other
    RETURN other.name AS recommended, count(t) AS sharedTopics
    ORDER BY sharedTopics DESC LIMIT 10`,
 
  // Query 6 – trending topics
  trendingTopics: `
    MATCH (t:Topic)
    WHERE t.isTrending = true
    RETURN t.name AS topic, t.popularity AS popularity
    ORDER BY t.popularity DESC`
};
 
app.get('/queries', (req, res) => res.json(Object.keys(SAVED_QUERIES)));
 
app.post('/queries/:name', async (req, res) => {
  try {
    const q = SAVED_QUERIES[req.params.name];
    if (!q) return res.status(404).json({ error: 'Query not found' });
    const records = await run(q, req.body || {});
    const result = records.map(r => {
      const obj = {};
      r.keys.forEach(k => { obj[k] = r.get(k); });
      return obj;
    });
    res.json(result);
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});
 
// ═══════════════════════════════════════════════════════════════════════════════
// START
// ═══════════════════════════════════════════════════════════════════════════════
const PORT = process.env.PORT || 3001;
app.listen(PORT, () => console.log(`API running on http://localhost:${PORT}`));
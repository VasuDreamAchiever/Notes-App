const express = require("express");
const router = express.Router();
const { pool } = require("../config/db");
const {
  getJson,
  setJson,
  invalidateNotesCache,
} = require("../config/redis");

const NOTE_FIELDS = `
  id,
  title,
  descrip,
  is_pinned AS "isPinned",
  is_archived AS "isArchived",
  is_deleted AS "isDeleted",
  created_at AS "createdAt",
  updated_at AS "updatedAt"
`;

const requestLogger = (req) => (message) =>
  console.log(`[Instance: ${req.instanceId}] ${message}`);

async function queryDatabase(req, operation, query, values = []) {
  const log = requestLogger(req);
  log(`[Database] ${operation} started.`);

  try {
    const result = await pool.query(query, values);
    log(`[Database] ${operation} completed; rows=${result.rowCount}.`);
    return result;
  } catch (error) {
    log(`[Database] ${operation} failed: ${error.message}`);
    throw error;
  }
}

async function getActiveNotes(req) {
  const log = requestLogger(req);
  const cached = await getJson("notes:active", log);
  if (cached !== null) {
    return cached;
  }

  const { rows } = await queryDatabase(
    req,
    "Fetch active notes",
    `SELECT ${NOTE_FIELDS}
     FROM notes
     WHERE is_deleted = false
     ORDER BY is_pinned DESC, updated_at DESC`,
  );

  await setJson("notes:active", rows, 60, log);
  return rows;
}

// GET /api/notes - Fetch all active (non-deleted) notes
router.get("/", async (req, res) => {
  try {
    res.json(await getActiveNotes(req));
  } catch (error) {
    res.status(500).json({
      message: "Server error while fetching notes",
      error: error.message,
    });
  }
});

// GET /api/notes/search?q=term - Search active notes using the shared Redis list cache
router.get("/search", async (req, res) => {
  const searchTerm = String(req.query.q || "").trim().toLocaleLowerCase();
  if (!searchTerm) {
    return res.status(400).json({ message: "A non-empty q parameter is required" });
  }

  try {
    const notes = await getActiveNotes(req);
    const matches = notes.filter((note) =>
      `${note.title}\n${note.descrip}`.toLocaleLowerCase().includes(searchTerm),
    );
    requestLogger(req)(
      `[Search] term matched ${matches.length} of ${notes.length} active notes.`,
    );
    res.json(matches);
  } catch (error) {
    res.status(500).json({
      message: "Server error while searching notes",
      error: error.message,
    });
  }
});

// GET /api/notes/trash - Fetch all deleted (bin) notes
router.get("/trash", async (req, res) => {
  const log = requestLogger(req);
  try {
    const cached = await getJson("notes:trash", log);
    if (cached !== null) {
      return res.json(cached);
    }

    const { rows } = await queryDatabase(
      req,
      "Fetch trashed notes",
      `SELECT ${NOTE_FIELDS}
       FROM notes
       WHERE is_deleted = true
       ORDER BY updated_at DESC`,
    );
    await setJson("notes:trash", rows, 60, log);
    res.json(rows);
  } catch (error) {
    res.status(500).json({
      message: "Server error while fetching trash notes",
      error: error.message,
    });
  }
});

// GET /api/notes/:id - Fetch one note, cached separately from the list
router.get("/:id", async (req, res) => {
  if (!/^\d+$/.test(req.params.id)) {
    return res.status(400).json({ message: "Note id must be a positive integer" });
  }

  const log = requestLogger(req);
  const cacheKey = `notes:item:${req.params.id}`;

  try {
    const cached = await getJson(cacheKey, log);
    if (cached !== null) {
      return res.json(cached);
    }

    const { rows } = await queryDatabase(
      req,
      "Fetch note by id",
      `SELECT ${NOTE_FIELDS} FROM notes WHERE id = $1`,
      [req.params.id],
    );
    if (rows.length === 0) {
      return res.status(404).json({ message: "Note not found" });
    }

    await setJson(cacheKey, rows[0], 60, log);
    res.json(rows[0]);
  } catch (error) {
    res.status(500).json({
      message: "Server error while fetching note",
      error: error.message,
    });
  }
});

// POST /api/notes - Create a new note
router.post("/", async (req, res) => {
  try {
    const { title, descrip } = req.body;
    if (!title && !descrip) {
      return res
        .status(400)
        .json({ message: "Note title or description is required" });
    }

    const { rows } = await queryDatabase(
      req,
      "Create note",
      `INSERT INTO notes (title, descrip)
       VALUES ($1, $2)
       RETURNING ${NOTE_FIELDS}`,
      [title || "", descrip || ""],
    );

    await invalidateNotesCache([rows[0].id], requestLogger(req));
    res.status(201).json(rows[0]);
  } catch (error) {
    res.status(500).json({
      message: "Server error while creating note",
      error: error.message,
    });
  }
});

// POST /api/notes/:id/duplicate - Create a copy of an active note
router.post("/:id/duplicate", async (req, res) => {
  if (!/^\d+$/.test(req.params.id)) {
    return res.status(400).json({ message: "Note id must be a positive integer" });
  }

  try {
    const { rows } = await queryDatabase(
      req,
      "Duplicate note",
      `INSERT INTO notes (title, descrip)
       SELECT CASE
                WHEN title = '' THEN 'Untitled note (copy)'
                ELSE title || ' (copy)'
              END,
              descrip
       FROM notes
       WHERE id = $1 AND is_deleted = false
       RETURNING ${NOTE_FIELDS}`,
      [req.params.id],
    );
    if (rows.length === 0) {
      return res.status(404).json({ message: "Active note not found" });
    }

    await invalidateNotesCache(
      [req.params.id, rows[0].id],
      requestLogger(req),
    );
    res.status(201).json(rows[0]);
  } catch (error) {
    res.status(500).json({
      message: "Server error while duplicating note",
      error: error.message,
    });
  }
});

// PATCH /api/notes/:id - Update note title and description
router.patch("/:id", async (req, res) => {
  try {
    const { title, descrip } = req.body;
    const updates = [];
    const values = [];

    if (title !== undefined) {
      values.push(title);
      updates.push(`title = $${values.length}`);
    }
    if (descrip !== undefined) {
      values.push(descrip);
      updates.push(`descrip = $${values.length}`);
    }

    updates.push("updated_at = NOW()");
    values.push(req.params.id);
    const { rows } = await queryDatabase(
      req,
      "Update note",
      `UPDATE notes
       SET ${updates.join(", ")}
       WHERE id = $${values.length}
       RETURNING ${NOTE_FIELDS}`,
      values,
    );
    if (rows.length === 0) {
      return res.status(404).json({ message: "Note not found" });
    }

    await invalidateNotesCache([req.params.id], requestLogger(req));
    res.json(rows[0]);
  } catch (error) {
    res.status(500).json({
      message: "Server error while updating note",
      error: error.message,
    });
  }
});

// PATCH /api/notes/:id/archive - Toggle archive status
router.patch("/:id/archive", async (req, res) => {
  try {
    const { rows } = await queryDatabase(
      req,
      "Toggle note archive",
      `UPDATE notes
       SET is_archived = NOT is_archived, updated_at = NOW()
       WHERE id = $1
       RETURNING ${NOTE_FIELDS}`,
      [req.params.id],
    );
    if (rows.length === 0) {
      return res.status(404).json({ message: "Note not found" });
    }

    await invalidateNotesCache([req.params.id], requestLogger(req));
    res.json(rows[0]);
  } catch (error) {
    res.status(500).json({
      message: "Server error while toggling archive status",
      error: error.message,
    });
  }
});

// PATCH /api/notes/:id/pin - Toggle pin status
router.patch("/:id/pin", async (req, res) => {
  try {
    const { rows } = await queryDatabase(
      req,
      "Toggle note pin",
      `UPDATE notes
       SET is_pinned = NOT is_pinned, updated_at = NOW()
       WHERE id = $1
       RETURNING ${NOTE_FIELDS}`,
      [req.params.id],
    );
    if (rows.length === 0) {
      return res.status(404).json({ message: "Note not found" });
    }

    await invalidateNotesCache([req.params.id], requestLogger(req));
    res.json(rows[0]);
  } catch (error) {
    res.status(500).json({
      message: "Server error while toggling pin status",
      error: error.message,
    });
  }
});

// PATCH /api/notes/:id/trash - Move to trash or restore
router.patch("/:id/trash", async (req, res) => {
  try {
    const { rows } = await queryDatabase(
      req,
      "Toggle note trash status",
      `UPDATE notes
       SET is_deleted = NOT is_deleted, updated_at = NOW()
       WHERE id = $1
       RETURNING ${NOTE_FIELDS}`,
      [req.params.id],
    );
    if (rows.length === 0) {
      return res.status(404).json({ message: "Note not found" });
    }

    await invalidateNotesCache([req.params.id], requestLogger(req));
    res.json(rows[0]);
  } catch (error) {
    res.status(500).json({
      message: "Server error while moving note to trash/restoring",
      error: error.message,
    });
  }
});

// DELETE /api/notes/:id - Delete permanently
router.delete("/:id", async (req, res) => {
  try {
    const { rowCount } = await queryDatabase(
      req,
      "Delete note",
      "DELETE FROM notes WHERE id = $1",
      [req.params.id],
    );
    if (rowCount === 0) {
      return res.status(404).json({ message: "Note not found" });
    }

    await invalidateNotesCache([req.params.id], requestLogger(req));
    res.json({ message: "Note deleted permanently", id: req.params.id });
  } catch (error) {
    res.status(500).json({
      message: "Server error while permanently deleting note",
      error: error.message,
    });
  }
});

module.exports = router;

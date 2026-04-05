    const express    = require('express');
    const http       = require('http');
    const { Server } = require('socket.io');
    const mysql      = require('mysql2/promise');
    const cors       = require('cors');
    const cron       = require('node-cron');
    const path       = require('path');

    const app    = express();
    const server = http.createServer(app);
    const io     = new Server(server, { cors: { origin: '*' } });

    app.use(cors());
    app.use(express.json());
    app.use(express.static(path.join(__dirname, 'public')));

    // ─── Koneksi MySQL ───────────────────────────────────────────
    const db = mysql.createPool({
    host:     process.env.DB_HOST       || 'localhost',
    user:     process.env.DB_USER       || 'root',
    password: process.env.DB_PASS       || '',
    database: process.env.DB_NAME       || 'smartfish_db',
    port:     process.env.DB_PORT       || 3306,
    });

    // ====================================================================
    //  API - ESP32 kirim data sensor
    //  POST /api/sensor
    // ====================================================================
    app.post('/api/sensor', async (req, res) => {
    try {
        const { ph, turbidity, water_ok } = req.body;

        // Simpan ke database
        await db.query(
        'INSERT INTO sensor_logs (ph, turbidity, water_ok) VALUES (?, ?, ?)',
        [ph, turbidity, water_ok ? 1 : 0]
        );

        // Broadcast realtime ke semua client website
        io.emit('sensorUpdate', {
        ph, turbidity, water_ok,
        time: new Date().toLocaleTimeString('id-ID')
        });

        // Kirim alert jika kondisi tidak normal
        if (!water_ok) {
        io.emit('waterAlert', { ph, turbidity });
        }

        res.json({ success: true });
    } catch (err) {
        console.error('[SENSOR]', err.message);
        res.status(500).json({ error: err.message });
    }
    });

    // ====================================================================
    //  API - ESP32 cek perintah motor dari website
    //  GET /api/motor-command
    // ====================================================================
    app.get('/api/motor-command', async (req, res) => {
    try {
        const [rows] = await db.query(
        'SELECT * FROM motor_commands WHERE executed=0 ORDER BY id ASC LIMIT 1'
        );
        if (rows.length > 0) {
        // Tandai sudah dieksekusi
        await db.query(
            'UPDATE motor_commands SET executed=1 WHERE id=?',
            [rows[0].id]
        );
        res.json({ run: true });
        } else {
        res.json({ run: false });
        }
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
    });

    // ====================================================================
    //  API - Website trigger motor manual
    //  POST /api/motor-trigger
    // ====================================================================
    app.post('/api/motor-trigger', async (req, res) => {
    try {
        await db.query('INSERT INTO motor_commands (executed) VALUES (0)');
        io.emit('motorTriggered', { time: new Date().toLocaleTimeString('id-ID') });
        console.log('[MOTOR] Perintah manual dari website');
        res.json({ success: true });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
    });

    // ====================================================================
    //  API - Ambil data history sensor
    //  GET /api/history?limit=20
    // ====================================================================
    app.get('/api/history', async (req, res) => {
    try {
        const limit = parseInt(req.query.limit) || 20;
        const [rows] = await db.query(
        'SELECT * FROM sensor_logs ORDER BY id DESC LIMIT ?',
        [limit]
        );
        res.json(rows);
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
    });

    // ====================================================================
    //  API - Ambil data chart 24 jam terakhir
    //  GET /api/chart
    // ====================================================================
    app.get('/api/chart', async (req, res) => {
    try {
        const [rows] = await db.query(
        `SELECT ph, turbidity, created_at FROM sensor_logs
        WHERE created_at >= NOW() - INTERVAL 24 HOUR
        ORDER BY created_at ASC`
        );
        res.json(rows);
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
    });

    // ====================================================================
    //  API - Statistik hari ini
    //  GET /api/stats
    // ====================================================================
    app.get('/api/stats', async (req, res) => {
    try {
        const [latest] = await db.query(
        'SELECT * FROM sensor_logs ORDER BY id DESC LIMIT 1'
        );
        const [today] = await db.query(
        `SELECT 
            AVG(ph)        as avg_ph,
            AVG(turbidity) as avg_turb,
            COUNT(*)       as total,
            SUM(CASE WHEN water_ok=0 THEN 1 ELSE 0 END) as total_alert
        FROM sensor_logs
        WHERE DATE(created_at) = CURDATE()`
        );
        const [motorToday] = await db.query(
        `SELECT COUNT(*) as total FROM motor_commands
        WHERE executed=1 AND DATE(created_at) = CURDATE()`
        );
        res.json({
        latest:      latest[0]     || {},
        today:       today[0]      || {},
        motor_today: motorToday[0].total
        });
    } catch (err) {
        res.status(500).json({ error: err.message });
    }
    });

    // ====================================================================
    //  API - CRUD Jadwal
    // ====================================================================
    app.get('/api/schedules', async (req, res) => {
    const [rows] = await db.query('SELECT * FROM feed_schedules ORDER BY feed_time');
    res.json(rows);
    });

    app.post('/api/schedules', async (req, res) => {
    const { label, feed_time } = req.body;
    const [r] = await db.query(
        'INSERT INTO feed_schedules (label, feed_time) VALUES (?, ?)',
        [label || 'Jadwal Baru', feed_time]
    );
    res.json({ success: true, id: r.insertId });
    });

    app.put('/api/schedules/:id', async (req, res) => {
    const { label, feed_time, is_active } = req.body;
    await db.query(
        'UPDATE feed_schedules SET label=?, feed_time=?, is_active=? WHERE id=?',
        [label, feed_time, is_active, req.params.id]
    );
    res.json({ success: true });
    });

    app.delete('/api/schedules/:id', async (req, res) => {
    await db.query('DELETE FROM feed_schedules WHERE id=?', [req.params.id]);
    res.json({ success: true });
    });

    // ====================================================================
    //  CRON - Cek jadwal pakan setiap menit
    // ====================================================================
    cron.schedule('* * * * *', async () => {
    const now  = new Date();
    const time = `${String(now.getHours()).padStart(2,'0')}:${String(now.getMinutes()).padStart(2,'0')}:00`;

    const [rows] = await db.query(
        'SELECT * FROM feed_schedules WHERE is_active=1 AND feed_time=?', [time]
    );

    if (rows.length > 0) {
        await db.query('INSERT INTO motor_commands (executed) VALUES (0)');
        io.emit('motorTriggered', {
        source: 'schedule',
        label:  rows[0].label,
        time:   time
        });
        console.log(`[CRON] Jadwal "${rows[0].label}" jam ${time} dieksekusi`);
    }
    });

    // ====================================================================
    //  SOCKET.IO
    // ====================================================================
    io.on('connection', (socket) => {
    console.log(`[WS] Client terhubung: ${socket.id}`);
    socket.on('disconnect', () => console.log(`[WS] Putus: ${socket.id}`));
    });

    
    const PORT = process.env.PORT || 3000;
    server.listen(PORT, () => {
        console.log('Smartfish Fedeer Jalan di Port ${PORT}');
    })
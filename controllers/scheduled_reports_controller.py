from flask import request, jsonify
from database.db_connection import get_db_connection

_SCHEMA_INITIALIZED = False

DEFAULT_REPORT_MASTER_OPTIONS = [
    ("1", "Year Wise Sales Comparison", "pdf", 10),
    ("2", "Sales By Zone", "pdf", 20),
    ("3", "Top 10 Tyre Types By Sales", "pdf", 30),
    ("4", "Actual Sales By Account Category (Cr)", "pdf", 40),
    ("5", "Non Billed Accounts %", "pdf", 50),
    ("6", "Overdue% (As On Date)", "pdf", 60),
    ("7", "Exposure %", "pdf", 70),
    ("8", "Sales Revenue", "pdf", 80),
    ("10", "Key Metrics", "pdf", 90),
    ("18", "All PDF Reports (Visual Analytics)", "pdf", 95),
    ("9", "Domestic Sales Excel Report (All Sheets)", "excel", 100),
    ("13", "Excel - Domestic Sales Value Achievement (Sheet 1)", "excel_sheet", 110),
    ("14", "Excel - Sales Number's (Sheet 2)", "excel_sheet", 120),
    ("15", "Excel - Sales Report by Values (Sheet 3)", "excel_sheet", 130),
    ("16", "Excel - Sales Summary in No's & Values (Sheet 4)", "excel_sheet", 140),
    ("17", "Excel - Day-Wise Comparison", "excel_sheet", 150),
]


def ensure_scheduled_reports_schema(cursor, conn):
    """Ensure scheduled_report_master exists (seeded once) and scheduled_reports has optional start_date/end_date."""
    global _SCHEMA_INITIALIZED
    if _SCHEMA_INITIALIZED:
        return
    try:
        cursor.execute("""
            CREATE TABLE IF NOT EXISTS `scheduled_report_master` (
                `id` INT AUTO_INCREMENT PRIMARY KEY,
                `report_value` VARCHAR(20) NOT NULL UNIQUE,
                `report_label` VARCHAR(255) NOT NULL,
                `category` VARCHAR(30) NOT NULL DEFAULT 'pdf',
                `sort_order` INT NOT NULL DEFAULT 100,
                `is_active` TINYINT(1) NOT NULL DEFAULT 1,
                `created_at` TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                `updated_at` TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
            )
        """)
        cursor.execute("SELECT COUNT(*) AS cnt FROM `scheduled_report_master`")
        row = cursor.fetchone()
        cnt = row["cnt"] if isinstance(row, dict) else (row[0] if row else 0)
        if cnt == 0:
            cursor.executemany(
                "INSERT IGNORE INTO `scheduled_report_master` (`report_value`, `report_label`, `category`, `sort_order`) VALUES (%s, %s, %s, %s)",
                DEFAULT_REPORT_MASTER_OPTIONS
            )

        cursor.execute("SHOW COLUMNS FROM `scheduled_reports`")
        cols = {
            (r["Field"] if isinstance(r, dict) else r[0]).lower()
            for r in cursor.fetchall()
        }
        if "start_date" not in cols:
            cursor.execute("ALTER TABLE `scheduled_reports` ADD COLUMN `start_date` DATE NULL DEFAULT NULL")
        if "end_date" not in cols:
            cursor.execute("ALTER TABLE `scheduled_reports` ADD COLUMN `end_date` DATE NULL DEFAULT NULL")
        conn.commit()
        _SCHEMA_INITIALIZED = True
    except Exception as e:
        print(f"[ScheduledReports] Schema init warning: {e}", flush=True)


def get_report_options_controller():
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        ensure_scheduled_reports_schema(cursor, conn)
        cursor.execute("""
            SELECT `report_value` AS `value`, `report_label` AS `label`, `category`
            FROM `scheduled_report_master`
            WHERE `is_active` = 1
            ORDER BY `sort_order` ASC, `id` ASC
        """)
        rows = cursor.fetchall()
        data = []
        for r in rows:
            if isinstance(r, dict):
                data.append({"value": str(r["value"]), "label": r["label"], "category": r["category"]})
            else:
                data.append({"value": str(r[0]), "label": r[1], "category": r[2]})
        return jsonify({"status": "success", "data": data}), 200
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()


def add_schedule_controller():
    data = request.json
    recipient_id = data.get('recipient_id')
    workspace_id = data.get('workspace_id')
    report_ids = data.get('report_ids', []) # List of selected report IDs, optional
    time = data.get('time')
    days = data.get('days', []) # List of strings like ['Monday', 'Tuesday']
    start_date = (data.get('start_date') or '').strip() or None
    end_date = (data.get('end_date') or '').strip() or None

    if not recipient_id or not workspace_id or not time or not days:
        return jsonify({"status": "error", "message": "recipient_id, workspace_id, time, and days are required"}), 400

    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        ensure_scheduled_reports_schema(cursor, conn)
        
        import json
        report_ids_str = json.dumps(report_ids)
        
        # Insert into scheduled_reports
        cursor.execute(
            "INSERT INTO scheduled_reports (recipient_id, workspace_id, report_ids, delivery_time, start_date, end_date) VALUES (%s, %s, %s, %s, %s, %s)",
            (recipient_id, workspace_id, report_ids_str, time, start_date, end_date)
        )
        schedule_id = cursor.lastrowid
        
        # Insert days into scheduled_report_days
        for day in days:
            cursor.execute(
                "INSERT INTO scheduled_report_days (schedule_id, day_of_week) VALUES (%s, %s)",
                (schedule_id, day)
            )
            
        conn.commit()
        return jsonify({"status": "success", "message": "Schedule created", "data": {"id": schedule_id}}), 201
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

def get_schedules_controller():
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        ensure_scheduled_reports_schema(cursor, conn)
        
        # Join to get all necessary info
        query = """
            SELECT 
                sr.id, sr.recipient_id, sr.workspace_id, sr.report_ids, sr.delivery_time as time,
                sr.start_date, sr.end_date,
                u.name as recipient_name, u.email as recipient_email,
                w.workspace_name
            FROM scheduled_reports sr
            JOIN users u ON sr.recipient_id = u.id
            LEFT JOIN workspaces w ON sr.workspace_id = w.id
            ORDER BY sr.id DESC
        """
        cursor.execute(query)
        schedules = cursor.fetchall()
        
        # Fetch days for each schedule
        import json
        for schedule in schedules:
            # format time delta to string HH:MM:SS
            schedule['time'] = str(schedule['time'])
            schedule['start_date'] = schedule['start_date'].strftime('%Y-%m-%d') if hasattr(schedule.get('start_date'), 'strftime') else (str(schedule['start_date']) if schedule.get('start_date') else None)
            schedule['end_date'] = schedule['end_date'].strftime('%Y-%m-%d') if hasattr(schedule.get('end_date'), 'strftime') else (str(schedule['end_date']) if schedule.get('end_date') else None)
            
            try:
                schedule['report_ids'] = json.loads(schedule['report_ids']) if schedule['report_ids'] else []
            except:
                schedule['report_ids'] = []
                
            cursor.execute("SELECT day_of_week FROM scheduled_report_days WHERE schedule_id = %s", (schedule['id'],))
            days = cursor.fetchall()
            schedule['days'] = [d['day_of_week'] for d in days]
            
        return jsonify({"status": "success", "data": schedules}), 200
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

def update_schedule_controller(schedule_id):
    data = request.json
    recipient_id = data.get('recipient_id')
    workspace_id = data.get('workspace_id')
    report_ids = data.get('report_ids', [])
    time = data.get('time')
    days = data.get('days', [])
    start_date = (data.get('start_date') or '').strip() or None
    end_date = (data.get('end_date') or '').strip() or None
    
    if not recipient_id or not workspace_id or not time or not days:
        return jsonify({"status": "error", "message": "recipient_id, workspace_id, time, and days are required"}), 400

    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        ensure_scheduled_reports_schema(cursor, conn)
        
        import json
        report_ids_str = json.dumps(report_ids)
        
        # Update main table
        cursor.execute(
            "UPDATE scheduled_reports SET recipient_id = %s, workspace_id = %s, report_ids = %s, delivery_time = %s, start_date = %s, end_date = %s WHERE id = %s",
            (recipient_id, workspace_id, report_ids_str, time, start_date, end_date, schedule_id)
        )
        
        if cursor.rowcount == 0:
            return jsonify({"status": "error", "message": "Schedule not found"}), 404
            
        # Delete existing days
        cursor.execute("DELETE FROM scheduled_report_days WHERE schedule_id = %s", (schedule_id,))
        
        # Insert new days
        for day in days:
            cursor.execute(
                "INSERT INTO scheduled_report_days (schedule_id, day_of_week) VALUES (%s, %s)",
                (schedule_id, day)
            )
            
        conn.commit()
        return jsonify({"status": "success", "message": "Schedule updated"}), 200
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

def delete_schedule_controller(schedule_id):
    try:
        conn = get_db_connection()
        cursor = conn.cursor()
        
        # Deleting from scheduled_reports will cascade to scheduled_report_days due to ON DELETE CASCADE
        cursor.execute("DELETE FROM scheduled_reports WHERE id = %s", (schedule_id,))
        conn.commit()
        
        if cursor.rowcount == 0:
            return jsonify({"status": "error", "message": "Schedule not found"}), 404
            
        return jsonify({"status": "success", "message": "Schedule deleted"}), 200
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500
    finally:
        if 'cursor' in locals(): cursor.close()
        if 'conn' in locals(): conn.close()

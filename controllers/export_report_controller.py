from helper.dashboard_cache_service import get_cached_component_data, set_cached_component_data
from flask import request, send_file, jsonify

import io

from openpyxl import Workbook

from openpyxl.styles import Font, Alignment, PatternFill, Border, Side



def generate_domestic_sales_excel(conn, session_id, year, month, day, return_worksheets=False, selected_sheets=None, include_day_wise=True, start_date=None, end_date=None):

    cursor = None

    try:

        try:

            # For mysql.connector

            cursor = conn.cursor(dictionary=True)

            is_mysql_connector = True

        except TypeError:

            # For pymysql

            import pymysql

            cursor = conn.cursor(pymysql.cursors.DictCursor)

            is_mysql_connector = False

        print(f"[Excel Export] Generating domestic sales report for {year}-{month}-{day} (sheets={selected_sheets}, day_wise={include_day_wise}, range={start_date}..{end_date})", flush=True)

        active_sheets = {"s1", "s2", "s3", "s4"} if selected_sheets is None else set(selected_sheets)
        has_custom_range = bool(start_date and end_date)
        custom_period_info = None
        if has_custom_range:
            from helper.period_filter_helper import parse_period_args
            custom_period_info = parse_period_args({"start_date": start_date, "end_date": end_date}, default_year=year, default_month=month, default_day=day)
            year = custom_period_info.get("year", year)
            month = custom_period_info.get("selected_month", month)
            if "selected_day" in custom_period_info:
                day = custom_period_info["selected_day"]
            elif custom_period_info.get("day_date"):
                try:
                    day = int(str(custom_period_info["day_date"]).split("-")[-1])
                except Exception:
                    pass

        rows = []

        rows_ws1 = []

        rows_ws2 = []

        rows_ws3 = []

        if has_custom_range and active_sheets:
            from helper.sap_connection import get_sap_connection_for_session
            hana_conn_cr, tunnel_cr, schema_cr = get_sap_connection_for_session(conn, session_id)
            if hana_conn_cr:
                try:
                    h_cur_cr = hana_conn_cr.cursor()
                    custom_period_info = parse_period_args(
                        {"start_date": start_date, "end_date": end_date},
                        default_year=year,
                        default_month=month,
                        default_day=day,
                        hana_cursor=h_cur_cr,
                        schema=schema_cr,
                    )
                    ym_cr = custom_period_info["cache_key"]
                    sel_d_cr = custom_period_info["day_date"]
                    if "s1" in active_sheets:
                        from controllers.domestic_sales_value_achievement_controller import query_domestic_sales_value_achievement_hana
                        rows = query_domestic_sales_value_achievement_hana(h_cur_cr, schema_cr, ym_cr, sel_d_cr, period_info=custom_period_info)
                    if "s2" in active_sheets:
                        from controllers.sales_numbers_report_controller import query_sales_numbers_hana
                        rows_ws1 = query_sales_numbers_hana(h_cur_cr, schema_cr, ym_cr, sel_d_cr, period_info=custom_period_info)
                    if "s3" in active_sheets:
                        from controllers.sales_report_by_values_controller import query_sales_report_by_values_hana
                        rows_ws2 = query_sales_report_by_values_hana(h_cur_cr, schema_cr, ym_cr, sel_d_cr, period_info=custom_period_info)
                    if "s4" in active_sheets:
                        from controllers.sales_summary_no_values_controller import query_sales_summary_no_values_hana
                        rows_ws3 = query_sales_summary_no_values_hana(h_cur_cr, schema_cr, ym_cr, sel_d_cr, period_info=custom_period_info)
                    h_cur_cr.close()
                except Exception as e_cr:
                    print(f"[Excel Export] Custom range HANA query error: {e_cr}", flush=True)
                finally:
                    try: hana_conn_cr.close()
                    except Exception: pass
                    if tunnel_cr:
                        try: tunnel_cr.stop()
                        except Exception: pass

        # Load directly from synced MySQL tables first (fast, reliable, no slow HANA query)
        ym_str = f"{year}{str(month).zfill(2)}"
        if cursor and not has_custom_range:
            try:
                cursor.execute("SELECT * FROM sales_summary_domestic_sales_value_achievement WHERE `session_id`=%s AND `year_month`=%s ORDER BY id ASC", (session_id, ym_str))
                c_rows = cursor.fetchall()
                if c_rows:
                    if any(float(r.get("prev_year_actual_month") or 0) > 3000 for r in c_rows) or len(c_rows) < 4:
                        print(f"[Excel Export] Stale or incomplete sheet 1 cache found ({len(c_rows)} rows). Ignoring cache.", flush=True)
                    else:
                        rows = c_rows
                        print(f"[Excel Export] Sheet 1 loaded {len(rows)} rows from synced table.", flush=True)
            except Exception as e:
                print(f"[Excel Export] Note on table fetch for sheet 1: {e}", flush=True)

            try:
                cursor.execute("SELECT * FROM sales_summary_sales_numbers WHERE `session_id`=%s AND `year_month`=%s ORDER BY is_total ASC, sort_order ASC, category ASC", (session_id, ym_str))
                c_rows1 = cursor.fetchall()
                if c_rows1:
                    rows_ws1 = c_rows1
                    print(f"[Excel Export] Sheet 2 loaded {len(rows_ws1)} rows from synced table.", flush=True)
            except Exception as e:
                print(f"[Excel Export] Note on table fetch for sheet 2: {e}", flush=True)

            try:
                cursor.execute("""
                    SELECT 
                        `zone_name`,
                        `prev_4w`, `prev_23w`, `prev_total`,
                        `target_4w`, `target_23w`, `target_total`,
                        `actual_4w`, `actual_23w`, `actual_total`,
                        `achievement_pct`, `sale_for_the_day`, `asking_rate`,
                        `achvt_4w`, `achvt_23w`, `achvt_total`
                    FROM sales_summary_sales_report_by_values 
                    WHERE `session_id`=%s AND `year_month`=%s 
                    ORDER BY is_total ASC, sort_order ASC
                """, (session_id, ym_str))
                c_rows2 = cursor.fetchall()
                if c_rows2:
                    rows_ws2 = c_rows2
                    print(f"[Excel Export] Sheet 3 loaded {len(rows_ws2)} rows from synced table.", flush=True)
            except Exception as e:
                print(f"[Excel Export] Note on table fetch for sheet 3: {e}", flush=True)

            try:
                cursor.execute("""
                    SELECT 
                        `zone_name`, `row_type`, `val_4w`, `val_23w`, `val_total`,
                        `tbb`, `tbr`, `lcv_b`, `lcv_r`, `scv_b`, `scv_r`,
                        `car_b`, `car_r`, `jeep_b`, `jeep_r`, `tr_fro`, `tr_rear`,
                        `tr_trail`, `adv`, `three_whlrs`, `scooter`, `motor`
                    FROM sales_summary_no_values 
                    WHERE `session_id`=%s AND `year_month`=%s 
                    ORDER BY sort_order ASC
                """, (session_id, ym_str))
                c_rows3 = cursor.fetchall()
                if c_rows3:
                    rows_ws3 = c_rows3
                    print(f"[Excel Export] Sheet 4 loaded {len(rows_ws3)} rows from synced table.", flush=True)
            except Exception as e:
                print(f"[Excel Export] Note on table fetch for sheet 4: {e}", flush=True)

        is_sap_session = False
        # Optional fallback to SAP HANA if any sheet table is empty or invalidated
        if not rows or not rows_ws1 or not rows_ws2 or not rows_ws3:
            from helper.sap_analytics_service import (
                get_sap_connection_for_session,
                query_domestic_sales_value_achievements_hana,
                query_sales_numbers_hana,
                query_sales_report_by_values_hana,
                query_sales_summary_in_no_and_values_hana,
                detect_sales_dates,
            )
            hana_conn, tunnel, schema = get_sap_connection_for_session(conn, session_id)
            is_sap_session = bool(hana_conn)
            if hana_conn:
                print(f"[Excel Export] Fallback to SAP HANA for session {session_id}...", flush=True)
                try:
                    h_cur = hana_conn.cursor()
                    year, month, day = detect_sales_dates(h_cur, schema, year, month, day)
                    if not rows:
                        rows = query_domestic_sales_value_achievements_hana(h_cur, schema, year, month, day)
                    if not rows_ws1:
                        rows_ws1 = query_sales_numbers_hana(h_cur, schema, year, month, day)
                    if not rows_ws2:
                        rows_ws2 = query_sales_report_by_values_hana(h_cur, schema, year, month, day)
                    if not rows_ws3:
                        rows_ws3 = query_sales_summary_in_no_and_values_hana(h_cur, schema, year, month, day)
                    h_cur.close()
                except Exception as e:
                    print(f"[Excel Export] Error executing SAP HANA fallback queries: {e}", flush=True)
                finally:
                    hana_conn.close()
                    if tunnel:
                        tunnel.stop()



        sync_row = None

        db_to_use = None

        if not rows and not is_sap_session:

            print(f"[Excel Export] Received session_id: {session_id}, year: {year}, month: {month}, day: {day}", flush=True)

            # Handle dynamic database based on session_id and where SP exists

            if session_id:

                cursor.execute("""

                    SELECT new_user_db, external_database

                    FROM external_db_sync_log 

                    WHERE session_id=%s AND new_user_db IS NOT NULL AND new_user_db != ''

                    ORDER BY id DESC LIMIT 1

                """, (session_id,))

                sync_rows = cursor.fetchall()

                print(f"[Excel Export] DB Sync Log returned {len(sync_rows)} rows for session {session_id}.", flush=True)

                if sync_rows:

                    sync_row = sync_rows[0]

                    new_user_db = sync_row['new_user_db']

                    external_database = sync_row['external_database']

                    

                    # Helper to check if SP exists

                    def sp_exists(db_name, sp_name):

                        if not db_name: return False

                        cursor.execute("""

                            SELECT ROUTINE_NAME 

                            FROM information_schema.routines 

                            WHERE ROUTINE_TYPE='PROCEDURE' 

                              AND ROUTINE_SCHEMA=%s 

                              AND ROUTINE_NAME=%s

                        """, (db_name, sp_name))

                        return bool(cursor.fetchall())

                    

                    if sp_exists(new_user_db, 'sp_domestic_sales_value_achivements'):

                        db_to_use = new_user_db

                    elif sp_exists(external_database, 'sp_domestic_sales_value_achivements'):

                        db_to_use = external_database

                        

                    print(f"[Excel Export] Selected DB: {db_to_use} (Fallback: {external_database})", flush=True)

                    

                    if db_to_use:

                        print(f"[Excel Export] Executing {db_to_use}.sp_domestic_sales_value_achivements...", flush=True)

                        try:

                            cursor.execute(f"CALL `{db_to_use}`.sp_domestic_sales_value_achivements(%s, %s, %s)", (year, month, day))

                        except Exception as e:

                            print(f"[Excel Export] SP execution failed: {e}", flush=True)

                    else:

                        print(f"[Excel Export] SP not found in assigned DBs. Skipping...", flush=True)

                else:

                    try:

                        cursor.execute("CALL sp_domestic_sales_value_achivements(%s, %s, %s)", (year, month, day))

                    except Exception as e:

                        print(f"[Excel Export] SP fallback execution failed: {e}", flush=True)

            else:

                try:

                    cursor.execute("CALL sp_domestic_sales_value_achivements(%s, %s, %s)", (year, month, day))

                except Exception as e:

                    print(f"[Excel Export] SP fallback execution failed: {e}", flush=True)

            

            print(f"[Excel Export] Fetching results...", flush=True)

            if is_mysql_connector:

                try:

                    # Try regular fetchall first

                    if cursor.description is not None:

                        rows = cursor.fetchall()

                except Exception: pass

                

                for result in cursor.stored_results():

                    fetched = result.fetchall()

                    if not rows and fetched:

                        rows = fetched

                

                while True:

                    try:

                        if not cursor.nextset(): break

                        if cursor.description is not None: cursor.fetchall()

                    except Exception: break

            else:

                if cursor.description is not None:

                    rows = cursor.fetchall()

                while True:

                    try:

                        if not cursor.nextset(): break

                        if cursor.description is not None: cursor.fetchall()

                    except Exception: break



        

        print(f"[Excel Export] sp_domestic_sales_value_achivements returned {len(rows)} rows.", flush=True)

        if len(rows) == 0:

            raise Exception("No sales data available. Files may still be processing or SP is missing.")

            

        print(f"[Excel Export] First row sample: {rows[0]}", flush=True)

            

        # Generate Excel

        wb = Workbook()

        ws = wb.active

        ws.title = "Domestic Sales Value Achv."

        

        import calendar

        month_abbr = calendar.month_abbr[month] if 1 <= month <= 12 else str(month)

        curr_year_str = str(year)[-2:]

        prev_year_str = str(year - 1)[-2:]

        

        # Add the 3 other sheets for the other sections requested by the user

        ws1 = wb.create_sheet("Sales Number's")

        ws1['A1'].value = "Sales Number's"

        ws1['A1'].font = Font(bold=True)

        

        ws2 = wb.create_sheet("Sales Report by Values")

        ws2['A1'].value = "Sales Report by Values"

        ws2['A1'].font = Font(bold=True)

        

        ws3 = wb.create_sheet("Sales Summary in No's & Values")

        ws3['A1'].value = "Sales Summary in No's & Values"

        ws3['A1'].font = Font(bold=True)

        

        # Styles

        bold_font = Font(bold=True)

        center_aligned_text = Alignment(horizontal="center", vertical="center", wrap_text=True)

        

        fill_title = PatternFill(start_color="CCFFFF", end_color="CCFFFF", fill_type="solid")

        fill_header = PatternFill(start_color="CCFFFF", end_color="CCFFFF", fill_type="solid")

        fill_total = PatternFill(start_color="E6E6FA", end_color="E6E6FA", fill_type="solid")

        fill_pink = PatternFill(start_color="E4DFEC", end_color="E4DFEC", fill_type="solid")

        fill_yellow = PatternFill(start_color="FFFF99", end_color="FFFF99", fill_type="solid")

        fill_blue = PatternFill(start_color="CCFFFF", end_color="CCFFFF", fill_type="solid")

        

        thin = Side(border_style="thin", color="000000")

        border = Border(top=thin, left=thin, right=thin, bottom=thin)



        # Title Row (Row 1)

        ws.merge_cells('A1:H1')

        cell = ws['A1']

        cell.value = "Domestic Sales Value Achievement"

        cell.font = bold_font

        cell.fill = fill_title

        cell.border = border

        cell.alignment = center_aligned_text

        

        # Headers Group 1 (Row 2)

        ws.merge_cells('A2:A3')

        ws['A2'].value = "Market Segment"

        ws.merge_cells('B2:C2')

        ws['B2'].value = f"{month_abbr}-{prev_year_str} Actual"

        ws.merge_cells('D2:H2')

        ws['D2'].value = f"Actual Sale for {month_abbr}-{curr_year_str}"

        

        for c in range(1, 9):

            ws.cell(row=2, column=c).border = border

            ws.cell(row=2, column=c).font = bold_font

            ws.cell(row=2, column=c).alignment = center_aligned_text

            ws.cell(row=2, column=c).fill = fill_header



        # Headers Group 2 (Row 3)

        h3 = ["Month", "MTD", "Target", "Actual", "% Achvd", f"Sale for\nday {day}", "Grth\nOver\nLYSMT"]

        for i, h in enumerate(h3, start=2):

            cell = ws.cell(row=3, column=i)

            cell.value = h

            cell.font = bold_font

            cell.alignment = center_aligned_text

            cell.fill = fill_header

            cell.border = border

            

        ws.cell(row=3, column=1).border = border

        ws.cell(row=3, column=1).fill = fill_header

        

        row_num = 4

        

        for row in rows:

            label = row.get('REPORT_NAME') or row.get('report_name') or row.get('MARKET_SEGMENT') or row.get('market_segment') or 'Unknown'

            

            # Use '0%' or '%' based on image

            achv = row.get('Achievement') if row.get('Achievement') is not None else row.get('achievement_pct')
            grth = row.get('Growth_Over_LYSMTD') if row.get('Growth_Over_LYSMTD') is not None else row.get('growth_over_lysmt')
            if isinstance(achv, (int, float)):
                achv = f"{round(achv)}%" if achv else "0%"
            elif achv is None:
                achv = '0%'

            if isinstance(grth, (int, float)):
                grth = f"{round(grth)}%" if grth else "0%"
            elif grth is None:
                grth = '0%'

            c1 = ws.cell(row=row_num, column=1, value=label)

            val_month = row.get('Month') if row.get('Month') is not None else row.get('prev_year_actual_month', row.get('month', 0))
            val_mtd = row.get('MTD') if row.get('MTD') is not None else row.get('prev_year_actual_mtd', row.get('mtd', 0))
            if float(val_month or 0) > 3000 and float(val_mtd or 0) > 0:
                val_month = val_mtd
            val_target = row.get('Target') if row.get('Target') is not None else row.get('target', 0)
            val_actual = row.get('Actual') if row.get('Actual') is not None else row.get('actual', 0)
            val_day = row.get('Sale_For_Day') if row.get('Sale_For_Day') is not None else (row.get('sale_for_the_day') if row.get('sale_for_the_day') is not None else row.get('sale_for_day', 0))

            c2 = ws.cell(row=row_num, column=2, value=val_month)

            c3 = ws.cell(row=row_num, column=3, value=val_mtd)

            c4 = ws.cell(row=row_num, column=4, value=val_target)

            c5 = ws.cell(row=row_num, column=5, value=val_actual)

            c6 = ws.cell(row=row_num, column=6, value=achv)

            c7 = ws.cell(row=row_num, column=7, value=val_day)

            c8 = ws.cell(row=row_num, column=8, value=grth)

            

            # Apply formatting
            is_grand_total = label.lower() == "domestic" or "total replacement" in label.lower() or "total (repl + export)" in label.lower() or label.strip().lower() == "total"
            is_subtotal = "OEM+STU+DEF" in label or "Repl" in label or ("Total" in label and not is_grand_total)
            is_purple = "Total" in label and ("4" in label or "2/3" in label)

            fill_color = None
            if is_grand_total:
                fill_color = fill_blue
            elif is_purple:
                fill_color = fill_pink
            elif is_subtotal:
                fill_color = fill_yellow

            

            for c in [c1, c2, c3, c4, c5, c6, c7, c8]:

                c.border = border

                if is_subtotal or is_grand_total or fill_color:

                    c.font = bold_font

                if fill_color:

                    c.fill = fill_color

                    

            c6.alignment = center_aligned_text

            c8.alignment = center_aligned_text

            

            row_num += 1





        # Adjust column widths for WS

        from openpyxl.utils import get_column_letter

        for idx, col in enumerate(ws.columns, start=1):

            max_length = 0

            column = get_column_letter(idx)

            for cell in col:

                try:

                    if len(str(cell.value)) > max_length:

                        max_length = len(str(cell.value))

                except:

                    pass

            adjusted_width = (max_length + 2)

            ws.column_dimensions[column].width = adjusted_width



        # ==========================================

        # POPULATE WS1 (Sales Summary)

        # ==========================================

        try:

            if not rows_ws1 and not is_sap_session:

                # Update SP call for WS1

                print(f"[Excel Export] Executing sp_sales_numbers for WS1...", flush=True)

                try:

                    if session_id and sync_row and db_to_use:

                        cursor.execute(f"CALL `{db_to_use}`.sp_sales_numbers(%s, %s, %s)", (year, month, day))

                    else:

                        cursor.execute("CALL sp_sales_numbers(%s, %s, %s)", (year, month, day))

                except Exception as e:

                    print(f"[Excel Export] WS1 SP failed: {e}", flush=True)

                print(f"[Excel Export] sp_sales_numbers finished.", flush=True)

                    

                if is_mysql_connector:

                    try:

                        if cursor.description is not None:

                            rows_ws1 = cursor.fetchall()

                    except Exception: pass

                    

                    for result in cursor.stored_results():

                        fetched = result.fetchall()

                        if not rows_ws1 and fetched:

                            rows_ws1 = fetched

                            

                    while True:

                        try:

                            if not cursor.nextset(): break

                            if cursor.description is not None: cursor.fetchall()

                        except Exception: break

                else:

                    if cursor.description is not None:

                        rows_ws1 = cursor.fetchall()

                    while True:

                        try:

                            if not cursor.nextset(): break

                            if cursor.description is not None: cursor.fetchall()

                        except Exception: break

                            

            print(f"[Excel Export] sp_sales_numbers returned {len(rows_ws1)} rows.", flush=True)

            if len(rows_ws1) > 0:

                print(f"[Excel Export] First row sample: {rows_ws1[0]}", flush=True)

                

            # Row 1 is intentionally left entirely blank and unstyled



            # Merge cells for title

            ws1.merge_cells('A1:J1')

            ws1['A1'].value = "Sales Number's"

            ws1['A1'].font = bold_font

            ws1['A1'].alignment = center_aligned_text

            ws1['A1'].fill = fill_title

            

            for c in range(2, 11):

                ws1.cell(row=1, column=c).border = border

                ws1.cell(row=1, column=c).fill = fill_title

            

            # Headers Group 1 (Row 2)

            fill_cat = PatternFill(start_color="FFFFFF", end_color="FFFFFF", fill_type="solid") # White

            fill_rep = PatternFill(start_color="FFFF99", end_color="FFFF99", fill_type="solid") # Yellow

            

            ws1.merge_cells('A2:A4')

            ws1['A2'].value = "Category"

            ws1['A2'].fill = fill_cat

            ws1.merge_cells('B2:J2')

            ws1['B2'].value = "Replacement"

            ws1['B2'].fill = fill_rep

            

            for c in range(1, 11):

                ws1.cell(row=2, column=c).border = border

                ws1.cell(row=2, column=c).font = bold_font

                ws1.cell(row=2, column=c).alignment = center_aligned_text



            # Headers Group 2 (Row 3 and Row 4)

            h3_headers = {

                2: f"{month_abbr}-{prev_year_str} Act", 3: "Target", 4: "Total", 5: "% Achv", 6: "Today", 

                7: "Dealer", 8: "Dist.", 9: "Fleet", 10: "Others"

            }

            

            for col, val in h3_headers.items():

                ws1.merge_cells(start_row=3, start_column=col, end_row=4, end_column=col)

                ws1.cell(row=3, column=col).value = val



            # Apply borders and formatting for rows 3 and 4 (No background fill)

            for r in [3, 4]:

                for c in range(2, 11):

                    cell = ws1.cell(row=r, column=c)

                    cell.border = border

                    cell.font = bold_font

                    cell.alignment = center_aligned_text

                    

            ws1.cell(row=3, column=1).border = border

            ws1.cell(row=4, column=1).border = border

                

            # Data rows

            r_idx = 5

            data_row_counter = 0

            

            fill_light_grey = PatternFill(start_color="F2F2F2", end_color="F2F2F2", fill_type="solid")

            

            def sv(val):

                if val is None or str(val).strip() == '': return ""

                try:

                    if float(val) == 0: return ""

                except ValueError:

                    pass

                return val

                

            for r in rows_ws1:

                cat = r.get('category', '')

                

                # Compute % Achv row-by-row since SP doesn't provide them

                tgt = float(r.get('target') or 0)
                tot = float(r.get('total') or 0)
                if r.get('achievement_pct') is not None:
                    achv1 = float(r.get('achievement_pct') or 0)
                else:
                    achv1 = round((tot / tgt * 100), 2) if tgt > 0 else 0

                achv1_str = f"{achv1}%" if tgt > 0 else "%"

                prev_val = r.get('prev_year_act') if r.get('prev_year_act') is not None else r.get('jul_act')

                c_cells = [
                    ws1.cell(row=r_idx, column=1, value=cat),
                    ws1.cell(row=r_idx, column=2, value=sv(prev_val)),
                    ws1.cell(row=r_idx, column=3, value=sv(r.get('target'))),
                    ws1.cell(row=r_idx, column=4, value=sv(r.get('total'))),
                    ws1.cell(row=r_idx, column=5, value=achv1_str),
                    ws1.cell(row=r_idx, column=6, value=sv(r.get('today'))),
                    ws1.cell(row=r_idx, column=7, value=sv(r.get('dealer'))),
                    ws1.cell(row=r_idx, column=8, value=sv(r.get('distributor'))),
                    ws1.cell(row=r_idx, column=9, value=sv(r.get('fleet'))),
                    ws1.cell(row=r_idx, column=10, value=sv(r.get('others'))),
                ]

                

                is_subtotal = "Total" in str(cat)

                

                f_color = None

                if is_subtotal:

                    f_color = fill_yellow

                elif cat in ["Pack Tube", "Treel"]:

                    f_color = fill_pink

                else:

                    data_row_counter += 1

                    if data_row_counter % 2 == 0:

                        f_color = fill_light_grey

                

                for cell in c_cells:

                    cell.border = border

                    

                    if is_subtotal:

                        cell.fill = fill_yellow

                        cell.font = bold_font

                    elif f_color == fill_pink:

                        cell.fill = fill_pink

                        cell.font = bold_font

                    elif f_color:

                        cell.fill = f_color

                        

                r_idx += 1

                

            from openpyxl.utils import get_column_letter

            for idx, col in enumerate(ws1.columns, start=1):

                max_length = 0

                column = get_column_letter(idx)

                for cell in col:

                    try:

                        if len(str(cell.value)) > max_length:

                            max_length = len(str(cell.value))

                    except:

                        pass

                adjusted_width = (max_length + 2)

                ws1.column_dimensions[column].width = adjusted_width

                

        except Exception as e:

            print(f"Error populating WS1 (Sales Summary): {e}")

        # ==========================================

        # POPULATE WS2 (Sales Report by Values)

        # ==========================================

        try:

            if not rows_ws2 and not is_sap_session:

                print(f"[Excel Export] Executing sp_sales_report_by_values for WS2...", flush=True)

                try:

                    if session_id and sync_row and db_to_use:

                        cursor.execute(f"CALL `{db_to_use}`.sp_sales_report_by_values(%s, %s, %s)", (year, month, day))

                    else:

                        cursor.execute("CALL sp_sales_report_by_values(%s, %s, %s)", (year, month, day))

                except Exception as e:

                    print(f"[Excel Export] WS2 SP failed: {e}", flush=True)

                print(f"[Excel Export] sp_sales_report_by_values finished.", flush=True)

                    

                if is_mysql_connector:

                    try:

                        if cursor.description is not None:

                            rows_ws2 = cursor.fetchall()

                    except Exception: pass

                    

                    for result in cursor.stored_results():

                        fetched = result.fetchall()

                        if not rows_ws2 and fetched:

                            rows_ws2 = fetched

                            

                    while True:

                        try:

                            if not cursor.nextset(): break

                            if cursor.description is not None: cursor.fetchall()

                        except Exception: break

                else:

                    if cursor.description is not None:

                        rows_ws2 = cursor.fetchall()

                    while True:

                        try:

                            if not cursor.nextset(): break

                            if cursor.description is not None: cursor.fetchall()

                        except Exception: break

                            

            print(f"[Excel Export] sp_sales_report_by_values returned {len(rows_ws2)} rows.", flush=True)



            fill_greyish = PatternFill(start_color="F2F2F2", end_color="F2F2F2", fill_type="solid")



            ws2.merge_cells('A1:P1')

            ws2['A1'].value = "Sales Report by Values ( In Crores / Rs. )"

            ws2['A1'].font = bold_font

            ws2['A1'].alignment = center_aligned_text

            ws2['A1'].fill = fill_greyish

            for c in range(1, 17):

                ws2.cell(row=1, column=c).border = border

                ws2.cell(row=1, column=c).fill = fill_greyish

            

            # Row 2

            ws2.merge_cells('A2:A4')

            ws2['A2'].value = "Zone"

            

            ws2.merge_cells('B2:D3')

            ws2['B2'].value = f"{month_abbr}-{prev_year_str} Actual"

            

            ws2.merge_cells('E2:P2')

            ws2['E2'].value = f"Actual Sale for {month_abbr}-{curr_year_str}"

            

            # Row 3

            ws2.merge_cells('E3:G3')

            ws2['E3'].value = "Target"

            ws2.merge_cells('H3:J3')

            ws2['H3'].value = "Actual Sales"

            ws2.merge_cells('K3:K4')

            ws2['K3'].value = "% Achvd"

            ws2.merge_cells('L3:L4')

            ws2['L3'].value = "Sale for\nthe Day"

            ws2.merge_cells('M3:M4')

            ws2['M3'].value = "Asking\nRate"

            ws2.merge_cells('N3:P3')

            ws2['N3'].value = "% Achvt."

            

            fill_orange = PatternFill(start_color="FCE4D6", end_color="FCE4D6", fill_type="solid")

            

            # Row 4 Subheaders

            sub_h = {

                2: "4 Whlrs.", 3: "2/3 Whlrs", 4: "Total",

                5: "4 Whlrs.", 6: "2/3 Whlrs", 7: "Total",

                8: "4 Whlrs", 9: "2/3 Whlrs", 10: "Total",

                14: "4 Whlrs", 15: "2/3 Whlrs", 16: "Total"

            }

            for col, val in sub_h.items():

                ws2.cell(row=4, column=col, value=val)

                

            # Apply styles for rows 2,3,4

            for r in range(2, 5):

                for c in range(1, 17):

                    cell = ws2.cell(row=r, column=c)

                    cell.border = border

                    cell.font = bold_font

                    cell.alignment = center_aligned_text

                    if c >= 14 and r == 3:

                        cell.fill = fill_orange

                    else:

                        cell.fill = fill_header



            # ---- Data rows: fully bound from SP, no Python calculation ----

            r_idx = 5

            fill_magenta = PatternFill(start_color="FFCCFF", end_color="FFCCFF", fill_type="solid")

            fill_light_pink = PatternFill(start_color="FFF0F5", end_color="FFF0F5", fill_type="solid")

            fill_green = PatternFill(start_color="CCFFCC", end_color="CCFFCC", fill_type="solid")



            def _fmt_pct(val):

                """Return as percent string; preserve if already has %, else convert float."""

                if val is None:

                    return "0%"

                s = str(val).strip()

                if s.endswith('%'):

                    return s

                try:

                    f = float(s)

                    return f"{int(round(f))}%" if f else "0%"

                except (ValueError, TypeError):

                    return s if s else "0%"



            for r in rows_ws2:

                # SP returns 16 columns in fixed positional order — use list(values()) for dynamic column names

                vals = list(r.values())   # [Zone, LY_4W, LY_23W, LY_Tot, Tgt_4W, Tgt_23W, Tgt_Tot, Act_4W, Act_23W, Act_Tot, %Achvd, SaleDay, AskRate, %4W, %23W, %Tot]

                zone = str(vals[0]).strip() if vals[0] is not None else ''

                is_total = zone.lower() == 'total' or 'total (repl + export)' in zone.lower()

                is_contribution = zone.lower().startswith('%')



                def _v(idx):

                    """Safely get value by position, return '' if out of range or None."""

                    return vals[idx] if idx < len(vals) and vals[idx] is not None else ''



                if is_contribution:

                    # % Contribution row — merge col 1-4, bind cols 5-16 from SP positionally

                    ws2.merge_cells(start_row=r_idx, start_column=1, end_row=r_idx, end_column=4)

                    ws2.cell(row=r_idx, column=1, value=zone).font = bold_font

                    ws2.cell(row=r_idx, column=1).alignment = center_aligned_text

                    for c in range(1, 5):

                        ws2.cell(row=r_idx, column=c).fill = fill_magenta

                        ws2.cell(row=r_idx, column=c).border = border



                    # Cols 5-16 → SP positions 4-15

                    contrib_fills = [

                        fill_light_pink, fill_light_pink, fill_yellow,   # Target 4W, 23W, Total

                        fill_green,      fill_light_pink, fill_yellow,   # Actual 4W, 23W, Total

                        fill_yellow,     fill_yellow,     fill_yellow,   # %Achvd, SaleDay, AskRate

                        fill_yellow,     fill_yellow,     fill_yellow    # %4W, %23W, %Tot

                    ]

                    for i in range(12):

                        col_num = 5 + i

                        raw = _v(4 + i)

                        val = raw if raw != '' else ''

                        cell = ws2.cell(row=r_idx, column=col_num, value=val)

                        cell.font = bold_font

                        cell.fill = contrib_fills[i]

                        cell.border = border

                        cell.alignment = center_aligned_text

                    r_idx += 1

                    continue



                # Normal zone row or Total row — bind all 16 columns by position

                row_fill = fill_yellow if is_total else None

                p_4w = r.get('prev_4w') if 'prev_4w' in r else _v(1)
                p_23w = r.get('prev_23w') if 'prev_23w' in r else _v(2)
                p_tot = r.get('prev_total') if 'prev_total' in r else _v(3)
                t_4w = r.get('target_4w') if 'target_4w' in r else _v(4)
                t_23w = r.get('target_23w') if 'target_23w' in r else _v(5)
                t_tot = r.get('target_total') if 'target_total' in r else _v(6)
                a_4w = r.get('actual_4w') if 'actual_4w' in r else _v(7)
                a_23w = r.get('actual_23w') if 'actual_23w' in r else _v(8)
                a_tot = r.get('actual_total') if 'actual_total' in r else _v(9)
                achv = r.get('achievement_pct') if 'achievement_pct' in r else _v(10)
                s_day = r.get('sale_for_the_day') if 'sale_for_the_day' in r else _v(11)
                ask = r.get('asking_rate') if 'asking_rate' in r else _v(12)
                ac_4w = r.get('achvt_4w') if 'achvt_4w' in r else _v(13)
                ac_23w = r.get('achvt_23w') if 'achvt_23w' in r else _v(14)
                ac_tot = r.get('achvt_total') if 'achvt_total' in r else _v(15)

                cells_data = [
                    (1,  zone),
                    (2,  sv(p_4w)),
                    (3,  sv(p_23w)),
                    (4,  sv(p_tot)),
                    (5,  sv(t_4w)),
                    (6,  sv(t_23w)),
                    (7,  sv(t_tot)),
                    (8,  sv(a_4w)),
                    (9,  sv(a_23w)),
                    (10, sv(a_tot)),
                    (11, _fmt_pct(achv)),
                    (12, sv(s_day)),
                    (13, sv(ask)),
                    (14, _fmt_pct(ac_4w)),
                    (15, _fmt_pct(ac_23w)),
                    (16, _fmt_pct(ac_tot)),
                ]

                for col_num, val in cells_data:

                    cell = ws2.cell(row=r_idx, column=col_num, value=val)

                    cell.border = border

                    cell.font = bold_font

                    if row_fill:

                        cell.fill = row_fill

                    if col_num in [11, 13, 14, 15, 16]:

                        cell.alignment = center_aligned_text



                r_idx += 1





            from openpyxl.utils import get_column_letter

            for idx, col in enumerate(ws2.columns, start=1):

                max_length = 0

                column = get_column_letter(idx)

                for cell in col:

                    try:

                        if cell.row == 1:

                            continue

                        if len(str(cell.value)) > max_length:

                            max_length = len(str(cell.value))

                    except:

                        pass

                ws2.column_dimensions[column].width = max_length + 2



        except Exception as e:

            print(f"Error populating WS2 (Sales Report by Values): {e}")



        # ==========================================

        # POPULATE WS3 (Sales Numbers)

        # ==========================================

        try:

            if not rows_ws3 and not is_sap_session:

                print(f"[Excel Export] Executing sp_sales_summary_in_no_and_values_for_month for WS3...", flush=True)

                try:

                    if session_id and sync_row and db_to_use:

                        cursor.execute(f"CALL `{db_to_use}`.sp_sales_summary_in_no_and_values_for_month(%s, %s, %s)", (year, month, day))

                    else:

                        cursor.execute("CALL sp_sales_summary_in_no_and_values_for_month(%s, %s, %s)", (year, month, day))

                except Exception as e:

                    print(f"[Excel Export] WS3 SP failed: {e}", flush=True)

                print(f"[Excel Export] sp_sales_summary_in_no_and_values_for_month finished.", flush=True)

                    

                if is_mysql_connector:

                    try:

                        if cursor.description is not None:

                            rows_ws3 = cursor.fetchall()

                    except Exception: pass

                    

                    for result in cursor.stored_results():

                        fetched = result.fetchall()

                        if not rows_ws3 and fetched:

                            rows_ws3 = fetched

                            

                    while True:

                        try:

                            if not cursor.nextset(): break

                            if cursor.description is not None: cursor.fetchall()

                        except Exception: break

                else:

                    if cursor.description is not None:

                        rows_ws3 = cursor.fetchall()

                    while True:

                        try:

                            if not cursor.nextset(): break

                            if cursor.description is not None: cursor.fetchall()

                        except Exception: break



            print(f"[Excel Export] sp_sales_summary_in_no_and_values_for_month returned {len(rows_ws3)} rows.", flush=True)



            ws3.merge_cells('A1:V1') # 22 columns (A to V)

            ws3['A1'].value = f"Sales Summary in No's & Values for {month_abbr}-{curr_year_str}"

            ws3['A1'].font = bold_font

            ws3['A1'].alignment = Alignment(horizontal='center', vertical='center')

            

            ws3_title_fill = PatternFill(start_color="FFF2CC", end_color="FFF2CC", fill_type="solid")

            for c in range(1, 23):

                ws3.cell(row=1, column=c).border = border

                ws3.cell(row=1, column=c).fill = ws3_title_fill



            if rows_ws3:

                fill_ws3_header = PatternFill(start_color="FFFFFF", end_color="FFFFFF", fill_type="solid") # White

                

                # Row 2: Grouped Headers

                ws3.merge_cells('A2:A3')

                ws3['A2'].value = "Zone"

                ws3.merge_cells('B2:B3')

                ws3['B2'].value = "Type"

                

                ws3.merge_cells('C2:E2')

                ws3['C2'].value = "Sales Values in( In Crores )"

                

                single_headers = {

                    6: "TBB\nTotal", 7: "TBR\nTotal",

                    8: "LCV\nBias", 9: "LCV\nRdl", 10: "SCV\nBias", 11: "SCV\nRdl",

                    12: "Car\nBias", 13: "Car\nRadial", 14: "Jeep\nBias", 15: "Jeep\nRadial",

                    16: "Tr. Fro", 17: "Tr. Rear", 18: "Trail", 19: "ADV", 20: "3 Whlrs",

                    21: "Scooter", 22: "Motor"

                }

                

                for col, val in single_headers.items():

                    ws3.merge_cells(start_row=2, start_column=col, end_row=3, end_column=col)

                    ws3.cell(row=2, column=col).value = val



                for c in range(1, 23):

                    cell = ws3.cell(row=2, column=c)

                    cell.font = bold_font

                    cell.alignment = center_aligned_text

                    cell.fill = fill_ws3_header

                    cell.border = border



                # Row 3: Sub Headers

                sub_h = {

                    3: "4 Whlrs.", 4: "2/3 Whlrs", 5: "Total"

                }

                for col, val in sub_h.items():

                    cell = ws3.cell(row=3, column=col, value=val)

                    cell.font = bold_font

                    cell.alignment = center_aligned_text

                    cell.fill = fill_ws3_header

                    cell.border = border

                

                # Apply borders to Row 3 merged cells

                for c in [1, 2] + list(single_headers.keys()):

                    ws3.cell(row=3, column=c).border = border

                    ws3.cell(row=3, column=c).fill = fill_ws3_header

                    

                # Data rows start at 4

                r_idx = 4

                

                fill_achv = PatternFill(start_color="E2EFDA", end_color="E2EFDA", fill_type="solid") # Light green



                # Bind directly from SP, which already has Actual, Target, Achv % and Grand Total rows

                for r in rows_ws3:

                    vals = list(r.values()) # 22 columns

                    zone_name = str(vals[0]).strip() if vals[0] is not None else ''

                    row_type = str(vals[1]).strip() if len(vals) > 1 and vals[1] is not None else ''

                    

                    is_grand_total = "Grand Total" in zone_name or "Total (Repl + Export)" in zone_name or zone_name.strip().lower() == "total"

                    is_target = "rget" in row_type.lower()

                    

                    for c_idx in range(1, 23):

                        val = vals[c_idx - 1] if c_idx - 1 < len(vals) else ''

                        if val is None:

                            val = ''

                            

                        cell = ws3.cell(row=r_idx, column=c_idx, value=val)

                        cell.border = border

                        

                        if is_grand_total or is_target:

                            cell.fill = fill_achv

                            

                        if is_grand_total:

                            cell.font = bold_font

                            

                        if c_idx > 2:

                            cell.alignment = Alignment(horizontal='right')

                        else:

                            cell.alignment = center_aligned_text

                            

                    r_idx += 1

                

                # Merge Zone cells vertically (every 3 rows, stopping before Grand Total)

                start_r = 4

                while start_r < r_idx:

                    cell_val = ws3.cell(row=start_r, column=1).value

                    if cell_val and "Grand Total" in str(cell_val):

                        # Merge Grand total's Zone cell spanning 3 rows

                        if start_r + 2 < r_idx:

                            ws3.merge_cells(start_row=start_r, start_column=1, end_row=start_r+2, end_column=1)

                            cell = ws3.cell(row=start_r, column=1)

                            cell.alignment = Alignment(horizontal='center', vertical='center')

                        break

                    

                    if start_r + 2 < r_idx:

                        ws3.merge_cells(start_row=start_r, start_column=1, end_row=start_r+2, end_column=1)

                        cell = ws3.cell(row=start_r, column=1)

                        cell.alignment = Alignment(horizontal='center', vertical='center')

                        cell.font = bold_font

                    start_r += 3

                    

                from openpyxl.utils import get_column_letter

                for idx, col in enumerate(ws3.columns, start=1):

                    max_length = 0

                    column = get_column_letter(idx)

                    for cell in col:

                        try:

                            if len(str(cell.value)) > max_length:

                                max_length = len(str(cell.value))

                        except:

                            pass

                    ws3.column_dimensions[column].width = max_length + 2



        except Exception as e:

            print(f"Error populating WS3 (Sales Numbers): {e}")



        # === MERGE SHEETS VERTICALLY ===

        if return_worksheets:

            return [ws, ws1, ws2, ws3]

            

        import copy

        import traceback

        def copy_sheet_vertically(source_ws, target_ws, start_row_offset):

            for row in source_ws.iter_rows():

                for cell in row:

                    if cell.value is None and not cell.has_style:

                        continue

                    

                    try:

                        col_idx = getattr(cell, 'col_idx', getattr(cell, 'column', 1))

                        new_cell = target_ws.cell(row=start_row_offset + cell.row - 1, column=col_idx, value=cell.value)

                        if cell.has_style:

                            if cell.font: new_cell.font = copy.copy(cell.font)

                            if cell.border: new_cell.border = copy.copy(cell.border)

                            if cell.fill: new_cell.fill = copy.copy(cell.fill)

                            if cell.alignment: new_cell.alignment = copy.copy(cell.alignment)

                            if cell.number_format: new_cell.number_format = cell.number_format

                    except Exception as e:

                        with open("error_log.txt", "a") as f:

                            f.write(f"Cell copy error: {e}\n")

            

            for merged_cell_range in source_ws.merged_cells.ranges:

                try:

                    min_col, min_row, max_col, max_row = merged_cell_range.bounds

                    target_ws.merge_cells(

                        start_row=min_row + start_row_offset - 1,

                        start_column=min_col,

                        end_row=max_row + start_row_offset - 1,

                        end_column=max_col

                    )

                except Exception as e:

                    with open("error_log.txt", "a") as f:

                        f.write(f"Merge error: {e}\n")



        try:
            if active_sheets:
                if "s1" in active_sheets:
                    current_max_row = ws.max_row
                    if "s3" in active_sheets:
                        current_max_row += 2
                        copy_sheet_vertically(ws2, ws, current_max_row)
                        current_max_row = ws.max_row
                    if "s2" in active_sheets:
                        current_max_row += 2
                        copy_sheet_vertically(ws1, ws, current_max_row)
                        current_max_row = ws.max_row
                    if "s4" in active_sheets:
                        current_max_row += 2
                        copy_sheet_vertically(ws3, ws, current_max_row)
                    wb.remove(ws1)
                    wb.remove(ws2)
                    wb.remove(ws3)
                    ws.title = "Summary Revised"
                else:
                    summary_ws = wb.create_sheet("Summary Revised")
                    sheet_order = [("s3", ws2), ("s2", ws1), ("s4", ws3)]
                    first_copied = True
                    for s_key, src_ws in sheet_order:
                        if s_key in active_sheets:
                            start_r = 1 if first_copied else (summary_ws.max_row + 2)
                            copy_sheet_vertically(src_ws, summary_ws, start_r)
                            first_copied = False
                    wb.remove(ws)
                    wb.remove(ws1)
                    wb.remove(ws2)
                    wb.remove(ws3)
            else:
                wb.remove(ws1)
                wb.remove(ws2)
                wb.remove(ws3)
                if include_day_wise:
                    wb.remove(ws)
                else:
                    ws.title = "Summary Revised"

        except Exception as e:

            with open("error_log.txt", "w") as f:

                f.write(f"Error merging sheets: {traceback.format_exc()}\n")

        # Build Day-wise comparison sheet when enabled
        if include_day_wise:
            try:
                build_day_wise_comparison_sheet(wb, conn, session_id, year, month, day, start_date=start_date, end_date=end_date)
            except Exception as e_day:
                print(f"[Excel Export] Warning: failed to build day-wise comparison sheet: {e_day}", flush=True)

        import os

        file_name = f"Summary Revised_{year}_{month}_{day}.xlsx"

        output_path = os.path.join(os.getcwd(), file_name)

        wb.save(output_path)

        

        return output_path



    except Exception as e:

        print(f"Error generating excel internally: {e}")

        return None

    finally:

        if cursor:

            cursor.close()


def build_day_wise_comparison_sheet(wb, conn, session_id, year, month, day, start_date=None, end_date=None):
    """
    Builds the 'Day-wise Comparison' worksheet comparing current period's sales
    with the same period from last year day-by-day.
    Strictly follows MOM (30.11.2026):
      - Segment: 10 (Replacement) and 50 (Export)
      - Division / SPART: 10 and 20
      - Country: IN, NP, BT
    """
    import calendar
    import datetime
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
    from openpyxl.utils import get_column_letter

    ws_day = wb.create_sheet(title="Day-wise Comparison")
    try:
        ws_day.views.sheetView[0].showGridLines = True
    except Exception:
        pass

    custom_range = bool(start_date and end_date)
    if custom_range:
        s_dt = datetime.datetime.strptime(str(start_date), "%Y-%m-%d").date()
        e_dt = datetime.datetime.strptime(str(end_date), "%Y-%m-%d").date()
        if e_dt < s_dt:
            s_dt, e_dt = e_dt, s_dt

        def _shift_year(d, delta_years):
            try:
                return d.replace(year=d.year + delta_years)
            except ValueError:
                return d.replace(year=d.year + delta_years, day=28)

        prev_s_dt = _shift_year(s_dt, -1)
        prev_e_dt = _shift_year(e_dt, -1)
        curr_start = s_dt.strftime("%Y-%m-%d")
        curr_end = e_dt.strftime("%Y-%m-%d")
        prev_start = prev_s_dt.strftime("%Y-%m-%d")
        prev_end = prev_e_dt.strftime("%Y-%m-%d")
        total_days = (e_dt - s_dt).days + 1
        prev_year = prev_s_dt.year
        curr_year_label = f"{s_dt.year}" if s_dt.year == e_dt.year else f"{s_dt.year}-{e_dt.year}"
        prev_year_label = f"{prev_s_dt.year}" if prev_s_dt.year == prev_e_dt.year else f"{prev_s_dt.year}-{prev_e_dt.year}"
        by_date = {}
    else:
        num_days_curr = calendar.monthrange(year, month)[1]
        prev_year = year - 1
        num_days_prev = calendar.monthrange(prev_year, month)[1]
        max_days = max(num_days_curr, num_days_prev)

        curr_start = f"{year}-{str(month).zfill(2)}-01"
        curr_end = f"{year}-{str(month).zfill(2)}-{str(num_days_curr).zfill(2)}"
        prev_start = f"{prev_year}-{str(month).zfill(2)}-01"
        prev_end = f"{prev_year}-{str(month).zfill(2)}-{str(num_days_prev).zfill(2)}"
        curr_year_label = f"{year}"
        prev_year_label = f"{prev_year}"

        daily_curr = {d: 0.0 for d in range(1, max_days + 1)}
        daily_prev = {d: 0.0 for d in range(1, max_days + 1)}

    hana_conn = None
    tunnel = None
    try:
        from helper.sap_analytics_service import get_sap_connection_for_session
        hana_conn, tunnel, schema = get_sap_connection_for_session(conn, session_id)
        if hana_conn:
            cur_h = hana_conn.cursor()
            if not custom_range:
                try:
                    from helper.period_filter_helper import get_rep_month_bounds
                    rc_s, rc_e = get_rep_month_bounds(cur_h, schema, f"{year}{str(month).zfill(2)}")
                    rp_s, rp_e = get_rep_month_bounds(cur_h, schema, f"{prev_year}{str(month).zfill(2)}")
                    if rc_s and rc_e:
                        curr_start, curr_end = rc_s, rc_e
                    if rp_s and rp_e:
                        prev_start, prev_end = rp_s, rp_e
                    if (rc_s and rc_e) or (rp_s and rp_e):
                        s_dt = datetime.datetime.strptime(curr_start, "%Y-%m-%d").date()
                        e_dt = datetime.datetime.strptime(curr_end, "%Y-%m-%d").date()
                        prev_s_dt = datetime.datetime.strptime(prev_start, "%Y-%m-%d").date()
                        prev_e_dt = datetime.datetime.strptime(prev_end, "%Y-%m-%d").date()
                        total_days = max((e_dt - s_dt).days + 1, (prev_e_dt - prev_s_dt).days + 1)
                        by_date = {}
                        custom_range = True
                except Exception:
                    pass
            else:
                try:
                    from helper.period_filter_helper import get_rep_months_for_range, get_rep_month_bounds
                    rep_ms = get_rep_months_for_range(cur_h, schema, curr_start, curr_end)
                    if len(rep_ms) == 1:
                        rc_s, rc_e = get_rep_month_bounds(cur_h, schema, rep_ms[0])
                        if rc_s == curr_start and rc_e == curr_end:
                            prev_ym = f"{int(rep_ms[0][:4]) - 1}{rep_ms[0][4:6]}"
                            rp_s, rp_e = get_rep_month_bounds(cur_h, schema, prev_ym)
                            if rp_s and rp_e:
                                prev_start, prev_end = rp_s, rp_e
                except Exception:
                    pass
            if custom_range and s_dt.day == 1:
                try:
                    from helper.period_filter_helper import get_rep_months_for_range, get_rep_month_bounds
                    rep_months = get_rep_months_for_range(cur_h, schema, curr_start, curr_end)
                    if rep_months:
                        rc_start, _ = get_rep_month_bounds(cur_h, schema, rep_months[0])
                        _, rc_end = get_rep_month_bounds(cur_h, schema, rep_months[-1])
                        if rc_start and rc_end:
                            s_dt = datetime.datetime.strptime(rc_start, "%Y-%m-%d").date()
                            e_dt = datetime.datetime.strptime(rc_end, "%Y-%m-%d").date()
                            curr_start = rc_start
                            curr_end = rc_end
                            total_days = max((e_dt - s_dt).days + 1, (prev_e_dt - prev_s_dt).days + 1)
                            curr_year_label = f"{s_dt.year}" if s_dt.year == e_dt.year else f"{s_dt.year}-{e_dt.year}"
                        first_prev_ym = f"{int(rep_months[0][:4]) - 1}{rep_months[0][4:6]}"
                        last_prev_ym = f"{int(rep_months[-1][:4]) - 1}{rep_months[-1][4:6]}"
                        rp_start, _ = get_rep_month_bounds(cur_h, schema, first_prev_ym)
                        _, rp_end = get_rep_month_bounds(cur_h, schema, last_prev_ym)
                        if rp_start and rp_end:
                            prev_s_dt = datetime.datetime.strptime(rp_start, "%Y-%m-%d").date()
                            prev_e_dt = datetime.datetime.strptime(rp_end, "%Y-%m-%d").date()
                            prev_start = rp_start
                            prev_end = rp_end
                            prev_year = prev_s_dt.year
                            prev_year_label = f"{prev_s_dt.year}" if prev_s_dt.year == prev_e_dt.year else f"{prev_s_dt.year}-{prev_e_dt.year}"
                except Exception as e_rep:
                    print(f"[Day-Wise Export] Rep month lookup note: {e_rep}", flush=True)
            base_union = f"""
                FROM (
                    SELECT "invoice_date", "ndp_value", "distribution_channel", "SPART", "dealer_code", "indicator_cancel", "LAND1"
                    FROM "{schema}"."ZPVF_SD_SalesHistory_01_TR"
                    WHERE ("distribution_channel" IN ('10', '50') OR "distribution_channel" IN (10, 50))
                      AND "SPART" IN ('10', '20')
                      AND COALESCE("indicator_cancel", '') <> 'X'
                      AND (
                          ("invoice_date" >= TO_DATE('{curr_start}', 'YYYY-MM-DD') AND "invoice_date" <= TO_DATE('{curr_end}', 'YYYY-MM-DD'))
                          OR
                          ("invoice_date" >= TO_DATE('{prev_start}', 'YYYY-MM-DD') AND "invoice_date" <= TO_DATE('{prev_end}', 'YYYY-MM-DD'))
                      )
                    UNION ALL
                    SELECT "invoice_date", "ndp_value", "distribution_channel", "SPART", "dealer_code", "indicator_cancel", "LAND1"
                    FROM "{schema}"."ZPVF_SD_CurrentSales_01_TR"
                    WHERE ("distribution_channel" IN ('10', '50') OR "distribution_channel" IN (10, 50))
                      AND "SPART" IN ('10', '20')
                      AND COALESCE("indicator_cancel", '') <> 'X'
                      AND (
                          ("invoice_date" >= TO_DATE('{curr_start}', 'YYYY-MM-DD') AND "invoice_date" <= TO_DATE('{curr_end}', 'YYYY-MM-DD'))
                          OR
                          ("invoice_date" >= TO_DATE('{prev_start}', 'YYYY-MM-DD') AND "invoice_date" <= TO_DATE('{prev_end}', 'YYYY-MM-DD'))
                      )
                ) s
                INNER JOIN "{schema}"."ZIVF_CustomerMaster_01_MD" cm
                    ON LTRIM(TRIM(s."dealer_code"), '0') = LTRIM(TRIM(cm."KUNNR"), '0')
                WHERE COALESCE(cm."KLABC", '') <> 'X'
                  AND (
                      (s."distribution_channel" IN ('10', 10) AND COALESCE(NULLIF(s."LAND1", ''), 'IN') IN ('IN', 'NP', 'BT'))
                      OR (s."distribution_channel" IN ('50', 50) AND TRIM(s."LAND1") IN ('NP', 'BT'))
                  )
            """
            if custom_range:
                day_query = f"""
                    SELECT 
                        TO_VARCHAR(s."invoice_date", 'YYYY-MM-DD') AS "InvDate",
                        SUM(COALESCE(s."ndp_value", 0)) / 10000000.0 AS "DailyVal"
                    {base_union}
                    GROUP BY TO_VARCHAR(s."invoice_date", 'YYYY-MM-DD')
                    ORDER BY "InvDate" ASC
                """
                cur_h.execute(day_query)
                for r in cur_h.fetchall():
                    if r[0]:
                        by_date[str(r[0])[:10]] = round(float(r[1] or 0.0), 2)
            else:
                day_query = f"""
                    SELECT 
                        DAYOFMONTH(s."invoice_date") AS "Day",
                        SUM(CASE WHEN s."invoice_date" >= TO_DATE('{curr_start}', 'YYYY-MM-DD') AND s."invoice_date" <= TO_DATE('{curr_end}', 'YYYY-MM-DD') THEN COALESCE(s."ndp_value", 0) ELSE 0 END) / 10000000.0 AS "Curr_Daily",
                        SUM(CASE WHEN s."invoice_date" >= TO_DATE('{prev_start}', 'YYYY-MM-DD') AND s."invoice_date" <= TO_DATE('{prev_end}', 'YYYY-MM-DD') THEN COALESCE(s."ndp_value", 0) ELSE 0 END) / 10000000.0 AS "Prev_Daily"
                    {base_union}
                    GROUP BY DAYOFMONTH(s."invoice_date")
                    ORDER BY "Day" ASC
                """
                cur_h.execute(day_query)
                for r in cur_h.fetchall():
                    d_num = int(r[0])
                    c_val = float(r[1] or 0.0)
                    p_val = float(r[2] or 0.0)
                    if d_num in daily_curr:
                        daily_curr[d_num] = round(c_val, 2)
                    if d_num in daily_prev:
                        daily_prev[d_num] = round(p_val, 2)
            cur_h.close()
    except Exception as e_h:
        print(f"[Day-Wise Export] Note on HANA daily query: {e_h}", flush=True)
    finally:
        if hana_conn:
            try: hana_conn.close()
            except Exception: pass
        if tunnel:
            try: tunnel.stop()
            except Exception: pass

    navy_fill = PatternFill(start_color="1F497D", end_color="1F497D", fill_type="solid")
    curr_hdr_fill = PatternFill(start_color="366092", end_color="366092", fill_type="solid")
    prev_hdr_fill = PatternFill(start_color="595959", end_color="595959", fill_type="solid")
    zebra_fill = PatternFill(start_color="F2F5F8", end_color="F2F5F8", fill_type="solid")
    tot_fill = PatternFill(start_color="DCE6F1", end_color="DCE6F1", fill_type="solid")

    font_title = Font(name="Calibri", size=14, bold=True, color="1F497D")
    font_sub = Font(name="Calibri", size=10, italic=True, color="595959")
    font_hdr = Font(name="Calibri", size=10, bold=True, color="FFFFFF")
    font_data = Font(name="Calibri", size=10)
    font_tot = Font(name="Calibri", size=10, bold=True, color="000000")

    thin_border = Border(
        left=Side(style='thin', color='BFBFBF'),
        right=Side(style='thin', color='BFBFBF'),
        top=Side(style='thin', color='BFBFBF'),
        bottom=Side(style='thin', color='BFBFBF')
    )
    tot_border = Border(
        top=Side(style='thin', color='000000'),
        bottom=Side(style='double', color='000000')
    )

    ws_day['A1'] = "REPLACEMENT SALES - DAY-WISE COMPARISON REPORT"
    ws_day['A1'].font = font_title
    if custom_range:
        ws_day['A2'] = f"Period: {curr_start} to {curr_end} vs {prev_start} to {prev_end} | Replacement (Div 10 & 20, Seg 10 & 50) | Values in ₹ Crores"
    else:
        month_name = calendar.month_name[month]
        ws_day['A2'] = f"Month: {month_name} {prev_year} vs {month_name} {year} | Replacement (Div 10 & 20, Seg 10 & 50) | Values in ₹ Crores"
    ws_day['A2'].font = font_sub

    headers = [
        "Day",
        f"Date ({prev_year_label})",
        f"Daily Sales {prev_year_label} (₹ Cr)",
        f"MTD Sales {prev_year_label} (₹ Cr)",
        f"Date ({curr_year_label})",
        f"Daily Sales {curr_year_label} (₹ Cr)",
        f"MTD Sales {curr_year_label} (₹ Cr)",
        "Daily Growth %",
        "MTD Growth %"
    ]
    for col_idx, h_text in enumerate(headers, 1):
        cell = ws_day.cell(row=4, column=col_idx, value=h_text)
        cell.font = font_hdr
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        if f"{curr_year_label}" in h_text and "Sales" in h_text:
            cell.fill = curr_hdr_fill
        elif f"{prev_year_label}" in h_text and "Sales" in h_text:
            cell.fill = prev_hdr_fill
        else:
            cell.fill = navy_fill
        cell.border = thin_border
    ws_day.row_dimensions[4].height = 28

    cum_curr = 0.0
    cum_prev = 0.0
    row_cursor = 5

    loop_count = total_days if custom_range else max_days
    for idx in range(1, loop_count + 1):
        if custom_range:
            d_curr = s_dt + datetime.timedelta(days=idx - 1)
            d_prev = prev_s_dt + datetime.timedelta(days=idx - 1)
            c_val = by_date.get(d_curr.strftime("%Y-%m-%d"), 0.0) if d_curr <= e_dt else 0.0
            p_val = by_date.get(d_prev.strftime("%Y-%m-%d"), 0.0) if d_prev <= prev_e_dt else 0.0
            dt_curr_str = d_curr.strftime("%d-%b-%Y") if d_curr <= e_dt else "-"
            dt_prev_str = d_prev.strftime("%d-%b-%Y") if d_prev <= prev_e_dt else "-"
        else:
            c_val = daily_curr.get(idx, 0.0)
            p_val = daily_prev.get(idx, 0.0)
            dt_curr_str = f"{str(idx).zfill(2)}-{month_name[:3]}-{year}" if idx <= num_days_curr else "-"
            dt_prev_str = f"{str(idx).zfill(2)}-{month_name[:3]}-{prev_year}" if idx <= num_days_prev else "-"

        cum_curr += c_val
        cum_prev += p_val

        d_growth = round(((c_val - p_val) * 100.0 / p_val), 2) if p_val > 0 else (100.0 if c_val > 0 else 0.0)
        m_growth = round(((cum_curr - cum_prev) * 100.0 / cum_prev), 2) if cum_prev > 0 else (100.0 if cum_curr > 0 else 0.0)

        row_vals = [
            f"Day {idx}",
            dt_prev_str,
            round(p_val, 2),
            round(cum_prev, 2),
            dt_curr_str,
            round(c_val, 2),
            round(cum_curr, 2),
            f"{d_growth:+.2f}%" if (c_val > 0 or p_val > 0) else "0.00%",
            f"{m_growth:+.2f}%" if (cum_curr > 0 or cum_prev > 0) else "0.00%"
        ]

        is_zebra = (idx % 2 == 0)
        for col_idx, val in enumerate(row_vals, 1):
            cell = ws_day.cell(row=row_cursor, column=col_idx, value=val)
            cell.font = font_data
            cell.border = thin_border
            if is_zebra:
                cell.fill = zebra_fill
            if col_idx in (1, 2, 5):
                cell.alignment = Alignment(horizontal="center", vertical="center")
            else:
                cell.alignment = Alignment(horizontal="right", vertical="center")
                if col_idx in (3, 4, 6, 7):
                    cell.number_format = '#,##0.00'

        row_cursor += 1

    tot_d_growth = round(((cum_curr - cum_prev) * 100.0 / cum_prev), 2) if cum_prev > 0 else 0.0
    tot_vals = [
        "Total",
        "",
        round(cum_prev, 2),
        round(cum_prev, 2),
        "",
        round(cum_curr, 2),
        round(cum_curr, 2),
        f"{tot_d_growth:+.2f}%",
        f"{tot_d_growth:+.2f}%"
    ]
    for col_idx, val in enumerate(tot_vals, 1):
        cell = ws_day.cell(row=row_cursor, column=col_idx, value=val)
        cell.font = font_tot
        cell.fill = tot_fill
        cell.border = tot_border
        if col_idx in (1, 2, 5):
            cell.alignment = Alignment(horizontal="center", vertical="center")
        else:
            cell.alignment = Alignment(horizontal="right", vertical="center")
            if col_idx in (3, 4, 6, 7):
                cell.number_format = '#,##0.00'
    ws_day.row_dimensions[row_cursor].height = 22

    col_widths = {1: 10, 2: 15, 3: 20, 4: 20, 5: 15, 6: 20, 7: 20, 8: 16, 9: 16}
    for col_idx, w in col_widths.items():
        col_letter = get_column_letter(col_idx)
        ws_day.column_dimensions[col_letter].width = w



def export_domestic_sales_report_controller(get_db_connection):

    conn = get_db_connection()

    if not conn:

        return jsonify({"status": "error", "message": "Database connection failed"}), 500



    try:

        # Check if the request is sending JSON body

        data = request.get_json(silent=True) or {}

        

        from datetime import datetime

        now = datetime.now()

        

        session_id = data.get("session_id") or request.args.get("session_id")

        year = data.get("year") or request.args.get("year")

        month = data.get("month") or request.args.get("month")

        day = data.get("day") or request.args.get("day")

        

        if not year or not month or not day:

            cursor = None

            try:

                try:

                    cursor = conn.cursor(dictionary=True)

                except TypeError:

                    import pymysql

                    cursor = conn.cursor(pymysql.cursors.DictCursor)

                

                db_to_use = None

                if session_id:

                    cursor.execute("""

                        SELECT new_user_db, external_database

                        FROM external_db_sync_log 

                        WHERE session_id=%s AND new_user_db IS NOT NULL AND new_user_db != ''

                        ORDER BY id DESC LIMIT 1

                    """, (session_id,))

                    row = cursor.fetchone()

                    if row:

                        db_to_use = row.get('new_user_db') or row.get('external_database')

                        

                table_prefix = f"`{db_to_use}`." if db_to_use else ""

                cursor.execute(f"SELECT MAX(billing__doc_date) as max_dt FROM {table_prefix}sales_data WHERE billing__doc_date <= CURDATE()")

                max_dt_row = cursor.fetchone()

                if max_dt_row and max_dt_row.get('max_dt'):

                    max_dt = max_dt_row['max_dt']

                    if not year: year = max_dt.year

                    if not month: month = max_dt.month

                    if not day: day = max_dt.day

            except Exception as e:

                print(f"[Excel Export] Failed to fetch max date: {e}")

            finally:

                if cursor:

                    try: cursor.close()

                    except: pass

                    

        # Fallback to now if DB didn't have data

        if not year: year = now.year

        if not month: month = now.month

        if not day: day = now.day



        # Convert to int just in case they were passed as strings in JSON

        year = int(year)

        month = int(month)

        day = int(day)



        output_path = generate_domestic_sales_excel(conn, session_id, year, month, day)

        

        if not output_path:

            return jsonify({"status": "error", "message": "Failed to generate excel file"}), 500

            

        import os

        from flask import send_file

        file_name = os.path.basename(output_path)

        return send_file(output_path, as_attachment=True, download_name=file_name)

        

    except Exception as e:

        print(f"Error in export_domestic_sales_report_controller: {e}")

        return jsonify({"status": "error", "message": str(e)}), 500

    finally:

        try:

            if conn and conn.is_connected():

                # Consume any trailing results before closing

                try:

                    conn.commit()

                except Exception:

                    pass

                conn.close()

        except Exception:

            try:

                conn.close()

            except: pass





def export_domestic_sales_preview_controller(get_db_connection):

    """Returns JSON preview data for the 4 report sections exactly as generated for Excel."""

    conn = get_db_connection()

    if not conn:

        return jsonify({"status": "error", "message": "Database connection failed"}), 500



    try:

        data = request.get_json(silent=True) or {}

        from datetime import datetime

        now = datetime.now()



        session_id = data.get("session_id") or request.args.get("session_id")

        year = data.get("year") or request.args.get("year")

        month = data.get("month") or request.args.get("month")

        day = data.get("day") or request.args.get("day")

        filter_context = f"{year or 'all'}_{month or 'all'}_{day or 'all'}"
        cached_prev = get_cached_component_data(conn, session_id, "domestic_sales_preview", filter_context)
        if not cached_prev:
            cached_prev = get_cached_component_data(conn, session_id, "domestic_sales_preview", "all")
        if cached_prev and isinstance(cached_prev.get("data"), dict) and cached_prev["data"].get("status") == "success":
            return jsonify(cached_prev["data"]), 200

        

        if not year or not month or not day:

            try:

                from helper.sap_analytics_service import get_sap_connection_for_session, detect_sales_dates

                hana_conn, tunnel, schema = get_sap_connection_for_session(conn, session_id)

                if hana_conn:

                    try:

                        h_cur = hana_conn.cursor()

                        year, month, day = detect_sales_dates(h_cur, schema, year, month, day)

                        h_cur.close()

                    finally:

                        hana_conn.close()

                        if tunnel:

                            tunnel.stop()

            except Exception as e:

                print(f"[Excel Export Preview] SAP date auto-detection failed: {e}")



        if not year or not month or not day:

            cursor = None

            try:

                try:

                    cursor = conn.cursor(dictionary=True)

                except TypeError:

                    import pymysql

                    cursor = conn.cursor(pymysql.cursors.DictCursor)

                

                db_to_use = None

                if session_id:

                    cursor.execute("""

                        SELECT new_user_db, external_database

                        FROM external_db_sync_log 

                        WHERE session_id=%s AND new_user_db IS NOT NULL AND new_user_db != ''

                        ORDER BY id DESC LIMIT 1

                    """, (session_id,))

                    row = cursor.fetchone()

                    if row:

                        db_to_use = row.get('new_user_db') or row.get('external_database')

                        

                table_prefix = f"`{db_to_use}`." if db_to_use else ""

                cursor.execute(f"SELECT MAX(billing__doc_date) as max_dt FROM {table_prefix}sales_data WHERE billing__doc_date <= CURDATE()")

                max_dt_row = cursor.fetchone()

                if max_dt_row and max_dt_row.get('max_dt'):

                    max_dt = max_dt_row['max_dt']

                    if not year: year = max_dt.year

                    if not month: month = max_dt.month

                    if not day: day = max_dt.day

            except Exception as e:

                print(f"[Excel Export Preview] Failed to fetch max date: {e}")

            finally:

                if cursor:

                    try: cursor.close()

                    except: pass



        # Fallback to now if DB didn't have data

        if not year: year = now.year

        if not month: month = now.month

        if not day: day = now.day



        year = int(year)

        month = int(month)

        day = int(day)



        import calendar

        month_abbr    = calendar.month_abbr[month] if 1 <= month <= 12 else str(month)

        curr_year_str = str(year)[-2:]

        prev_year_str = str(year - 1)[-2:]



        # Get the worksheets in memory (this doesn't save to disk)

        worksheets = generate_domestic_sales_excel(conn, session_id, year, month, day, return_worksheets=True)

        if not worksheets or len(worksheets) < 4:

            raise Exception("Failed to generate Excel worksheets for preview.")



        def extract_ws_matrix(worksheet):

            # 1. Identify merged cells

            merged_map = {}

            for merged_range in worksheet.merged_cells.ranges:

                min_col, min_row, max_col, max_row = merged_range.bounds

                # Mark top-left as root

                merged_map[(min_row, min_col)] = {

                    "rowSpan": max_row - min_row + 1,

                    "colSpan": max_col - min_col + 1

                }

                # Mark others as skipped

                for r in range(min_row, max_row + 1):

                    for c in range(min_col, max_col + 1):

                        if r == min_row and c == min_col:

                            continue

                        merged_map[(r, c)] = {"skip": True}



            matrix = []

            max_r = worksheet.max_row

            max_c = worksheet.max_column



            for r in range(1, max_r + 1):

                row_data = []

                for c in range(1, max_c + 1):

                    merge_info = merged_map.get((r, c))

                    if merge_info and merge_info.get("skip"):

                        continue

                    

                    cell = worksheet.cell(row=r, column=c)

                    val = cell.value

                    

                    # Formatter logic matching excel styling visually where possible

                    display_val = ""

                    if isinstance(val, (int, float)) or type(val).__name__ == 'Decimal':

                        is_percent = False

                        if cell.number_format and '%' in cell.number_format:

                            is_percent = True

                        elif cell.value is not None and isinstance(cell.value, str) and '%' in cell.value:

                            is_percent = True

                            

                        if is_percent:

                            # if it's already a string with %, we don't multiply. But val is float here

                            display_val = f"{int(round(float(val) * 100))}%"

                        else:

                            if isinstance(val, float) or type(val).__name__ == 'Decimal':

                                display_val = f"{float(val):.2f}"

                            else:

                                display_val = str(val)

                    elif val is None:

                        display_val = ""

                    else:

                        display_val = str(val)



                    # Try to extract bgColor

                    bgColor = None

                    if cell.fill and cell.fill.start_color and hasattr(cell.fill.start_color, 'index'):

                        idx = cell.fill.start_color.index

                        if isinstance(idx, str) and idx not in ("00000000", "FFFFFFFF", "0"):

                            if len(idx) == 8:

                                bgColor = "#" + idx[2:]

                            elif len(idx) == 6:

                                bgColor = "#" + idx



                    is_bold = bool(cell.font and cell.font.bold)

                    align = cell.alignment.horizontal if cell.alignment and cell.alignment.horizontal else "left"



                    cell_dict = {

                        "value": display_val,

                        "colSpan": merge_info.get("colSpan", 1) if merge_info else 1,

                        "rowSpan": merge_info.get("rowSpan", 1) if merge_info else 1,

                        "bgColor": bgColor,

                        "bold": is_bold,

                        "align": align

                    }

                    row_data.append(cell_dict)

                matrix.append(row_data)



            # Trim trailing empty rows to keep the payload clean

            while matrix and all(cell.get("value") == "" for cell in matrix[-1]):

                matrix.pop()

            return matrix



        # The sheets are returned as: ws (Sheet 1), ws1 (Sheet 2), ws2 (Sheet 3), ws3 (Sheet 4)

        m1 = extract_ws_matrix(worksheets[0])

        m2 = extract_ws_matrix(worksheets[1])

        m3 = extract_ws_matrix(worksheets[2])

        m4 = extract_ws_matrix(worksheets[3])



        result_payload = {
            "status": "success",
            "meta": {
                "year": year, "month": month, "day": day,
                "month_abbr": month_abbr,
                "curr_year": curr_year_str, "prev_year": prev_year_str
            },
            "sections": {
                "s1": {"title": f"Domestic Sales Value Achievement - {month_abbr}-{curr_year_str}", "matrix": m1},
                "s2": {"title": f"Sales Numbers - {month_abbr}-{curr_year_str}", "matrix": m2},
                "s3": {"title": f"Sales Report by Values (Cr) - {month_abbr}-{curr_year_str}", "matrix": m3},
                "s4": {"title": f"Sales Summary in No and Values - {month_abbr}-{curr_year_str}", "matrix": m4}
            }
        }
        set_cached_component_data(conn, session_id, "domestic_sales_preview", result_payload, "all")
        return jsonify(result_payload), 200

    except Exception as e:

        import traceback

        print(f"[Preview] Error: {traceback.format_exc()}")

        return jsonify({"status": "error", "message": str(e)}), 500

    finally:

        try:

            if conn and conn.is_connected():

                # Consume any trailing results before closing

                try: conn.commit()

                except Exception: pass

                conn.close()

        except Exception:

            try: conn.close()

            except: pass







import csv

import re

from flask import Response, make_response



def export_query_csv_controller(get_db_connection):

    """

    On-demand streaming CSV export for query results.

    Executes the SQL query on live database (SAP HANA or MySQL) and streams 

    the result as a CSV attachment with EXACT database column names as headers.

    Zero files are saved on disk.

    """

    if request.method == "OPTIONS":

        resp = make_response("", 200)

        resp.headers["Access-Control-Allow-Origin"] = "*"

        resp.headers["Access-Control-Allow-Methods"] = "POST, OPTIONS"

        resp.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization, X-Requested-With, Accept, user-id, user_id, *"

        return resp



    conn = None

    hana_conn = None

    tunnel = None

    cursor = None

    try:

        data = request.json or {}

        session_id = data.get("session_id")

        sql_query = data.get("sql_query", "").strip()

        query_b64 = data.get("query_b64") or data.get("sql_query_b64") or ""
        if not sql_query and query_b64:
            import base64
            try:
                sql_query = base64.b64decode(query_b64).decode("utf-8").strip()
            except Exception as e:
                print(f"[CSV Export] Base64 decode error: {e}", flush=True)

        filename = data.get("filename", "").strip()

        user_id = data.get("user_id") or request.headers.get("user-id") or request.headers.get("user_id")

        # Strip markdown code blocks and trailing semicolons
        sql_query = re.sub(r"^```(?:sql)?\s*", "", sql_query, flags=re.IGNORECASE)
        sql_query = re.sub(r"\s*```$", "", sql_query)
        sql_query = sql_query.strip().rstrip("; \t\n\r")
        print(f"[CSV Export] Prepared query for execution (len {len(sql_query)}): {sql_query[:100]}...", flush=True)



        if not sql_query:

            resp = jsonify({"status": "error", "message": "Missing sql_query"})

            resp.headers["Access-Control-Allow-Origin"] = "*"

            return resp, 400



        if not filename:

            filename = f"export_{session_id or 'data'}.csv"

        if not filename.endswith(".csv"):

            filename += ".csv"



        # Sanitize filename

        safe_filename = re.sub(r'[^a-zA-Z0-9_.-]+', '_', filename)

        try:
            from utils.csv_cache import get_cached_csv
            cached_csv = get_cached_csv(session_id, sql_query)
            if cached_csv is not None:
                return Response(
                    cached_csv,
                    mimetype="text/csv",
                    headers={
                        "Content-Disposition": f"attachment; filename={safe_filename}",
                        "Content-Type": "text/csv; charset=utf-8",
                        "Access-Control-Allow-Origin": "*",
                        "Access-Control-Allow-Methods": "POST, OPTIONS",
                        "Access-Control-Allow-Headers": "Content-Type, Authorization, X-Requested-With, Accept, user-id, user_id, *",
                    }
                )
        except Exception as _cache_err:
            print(f"[CSV Cache] lookup error: {_cache_err}", flush=True)



        conn = get_db_connection()

        if not conn:

            resp = jsonify({"status": "error", "message": "Failed to connect to database"})

            resp.headers["Access-Control-Allow-Origin"] = "*"

            return resp, 500



        from controllers.dashboard_visuals import get_sap_connection_for_session
        hana_conn, tunnel, sap_schema = get_sap_connection_for_session(conn, session_id, user_id=user_id)
        # Fallback 1: Resolve actual workspace session_id if needed
        if not hana_conn and session_id:
            try:
                cur_ws = conn.cursor(dictionary=True) if hasattr(conn, "cursor") else conn.cursor()
                cur_ws.execute("SELECT session_id, user_id FROM workspaces WHERE id = %s OR name = %s OR session_id = %s LIMIT 1", (str(session_id), str(session_id), str(session_id)))
                ws_row = cur_ws.fetchone()
                if ws_row and ws_row.get("session_id"):
                    hana_conn, tunnel, sap_schema = get_sap_connection_for_session(conn, ws_row["session_id"], user_id=ws_row.get("user_id") or user_id)
                try: cur_ws.close()
                except Exception: pass
            except Exception as e:
                print(f"[CSV Export] Workspace lookup note: {e}", flush=True)
        # Fallback 2: Any active SAP HANA credential in database_credential
        if not hana_conn:
            try:
                cur_fb = conn.cursor(dictionary=True) if hasattr(conn, "cursor") else conn.cursor()
                cur_fb.execute("SELECT session_id, user_id FROM database_credential WHERE LOWER(TRIM(db_type)) IN ('hana', 'sap_hana', 'saphana', 'sap', 'sap_datasphere') ORDER BY id DESC LIMIT 1")
                fb_row = cur_fb.fetchone()
                if fb_row:
                    hana_conn, tunnel, sap_schema = get_sap_connection_for_session(conn, fb_row.get("session_id"), user_id=fb_row.get("user_id") or user_id)
                try: cur_fb.close()
                except Exception: pass
            except Exception as e:
                print(f"[CSV Export] Credential fallback note: {e}", flush=True)
        is_hana = bool(hana_conn)
        print(f"[CSV Export] HANA Connection resolved: {is_hana}, schema: {sap_schema}", flush=True)



        if is_hana:

            cursor = hana_conn.cursor()

            schema = sap_schema or "SAP_S4"

            try:

                cursor.execute(f'SET SCHEMA "{schema}"')

            except Exception:

                pass

            cursor.execute(sql_query)

        else:

            cursor = conn.cursor()

            cursor.execute(sql_query)



        # Extract EXACT column names from database cursor
        cols = [desc[0] for desc in cursor.description] if cursor.description else []

        output = io.StringIO()
        writer = csv.writer(output, lineterminator="\r\n")
        writer.writerow(cols)

        # Write data rows
        rows = cursor.fetchall()
        for r in rows:
            if r is None:
                row_vals = ["" for _ in cols]
            elif isinstance(r, dict):
                row_vals = [str(r.get(c)) if r.get(c) is not None else "" for c in cols]
            else:
                # Handle stringified tuple/list representation if present
                if isinstance(r, str):
                    s = r.strip()
                    if (s.startswith("(") and s.endswith(")")) or (s.startswith("[") and s.endswith("]")):
                        import ast
                        try:
                            parsed = ast.literal_eval(s)
                            if isinstance(parsed, (list, tuple)):
                                r = parsed
                        except Exception:
                            try:
                                import csv as _csv, io as _io
                                parsed = next(_csv.reader(_io.StringIO(s[1:-1]), quotechar="'", skipinitialspace=True))
                                if parsed:
                                    r = parsed
                            except Exception:
                                pass

                # Handle tuple, list, hdbcli ResultRow, pyodbc.Row, or any sequence/iterable
                if isinstance(r, (list, tuple)) or (hasattr(r, "__iter__") and not isinstance(r, (str, bytes, dict))):
                    vals = list(r)
                    # Check if single item in vals was a stringified tuple
                    if len(vals) == 1 and len(cols) > 1 and isinstance(vals[0], str):
                        s = vals[0].strip()
                        if (s.startswith("(") and s.endswith(")")) or (s.startswith("[") and s.endswith("]")):
                            import ast
                            try:
                                parsed = ast.literal_eval(s)
                                if isinstance(parsed, (list, tuple)):
                                    vals = list(parsed)
                            except Exception:
                                try:
                                    import csv as _csv, io as _io
                                    parsed = next(_csv.reader(_io.StringIO(s[1:-1]), quotechar="'", skipinitialspace=True))
                                    if parsed:
                                        vals = list(parsed)
                                except Exception:
                                    pass
                    row_vals = [str(val) if val is not None else "" for val in vals]
                elif hasattr(r, "__getitem__") and hasattr(r, "__len__") and len(r) == len(cols):
                    row_vals = [str(r[i]) if r[i] is not None else "" for i in range(len(cols))]
                else:
                    row_vals = [str(r)]

            writer.writerow(row_vals)

        # Prepend UTF-8 BOM so Microsoft Excel correctly renders all columns and UTF-8 characters
        csv_content = "\ufeff" + output.getvalue()
        output.close()

        try:
            from utils.csv_cache import cache_csv_content
            cache_csv_content(session_id, sql_query, csv_content, len(rows))
        except Exception as _cache_store_err:
            print(f"[CSV Cache] store error: {_cache_store_err}", flush=True)

        print(f"[CSV Export] Streamed {len(rows)} rows with exact columns: {cols} as '{safe_filename}'", flush=True)



        resp = Response(

            csv_content,

            mimetype="text/csv",

            headers={

                "Content-Disposition": f"attachment; filename={safe_filename}",

                "Content-Type": "text/csv; charset=utf-8",

                "Access-Control-Allow-Origin": "*",

                "Access-Control-Allow-Methods": "POST, OPTIONS",

                "Access-Control-Allow-Headers": "Content-Type, Authorization, X-Requested-With, Accept, user-id, user_id, *",

            }

        )

        return resp



    except Exception as exc:

        print(f"[CSV Export] Query execution failed: {exc}", flush=True)

        resp = jsonify({"status": "error", "message": str(exc)})

        resp.headers["Access-Control-Allow-Origin"] = "*"

        return resp, 500



    finally:

        if cursor:

            try: cursor.close()

            except Exception: pass

        if hana_conn:

            try: hana_conn.close()

            except Exception: pass

        if tunnel:

            try: tunnel.stop()

            except Exception: pass

        if conn and hasattr(conn, "is_connected") and conn.is_connected():

            try: conn.close()

            except Exception: pass


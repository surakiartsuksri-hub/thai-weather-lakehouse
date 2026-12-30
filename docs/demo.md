# Offline demo · เปรียบเทียบอากาศ 3 เมืองใน 1 วัน

[กลับไปหน้าโปรเจกต์](../README.md) · [โค้ดสาธิต](../examples/verify_demo.py) · [SQL](../examples/compare_cities.sql) · [ชุดทดสอบ](../tests/test_demo.py)

วันที่ 1 กันยายน 2025 **กรุงเทพฯ มีอุณหภูมิเฉลี่ยสูงสุดที่ 30.08 °C**
สูงกว่าเชียงใหม่ 3.27 °C ส่วนเชียงใหม่มีความชื้นสัมพัทธ์เฉลี่ยสูงสุดที่ 86.46%
ข้อมูลนี้ครอบคลุมเพียงวันเดียว จึงใช้สรุปสภาพอากาศทั้งปีไม่ได้

| เมือง | ชั่วโมงที่ไม่ซ้ำ | อุณหภูมิเฉลี่ย (°C) | ความชื้นเฉลี่ย (%) | ชั่วโมงที่มีข้อมูลฝน | ฝนสะสม (มม.) |
| --- | ---: | ---: | ---: | ---: | ---: |
| กรุงเทพฯ | 24 | 30.08 | 74.79 | 23/24 | — |
| ภูเก็ต | 24 | 27.33 | 84.92 | 23/24 | — |
| เชียงใหม่ | 24 | 26.81 | 86.46 | 23/24 | — |

**ทำไมยอดฝนจึงว่าง** ค่าฝนแต่ละค่าครอบคลุมชั่วโมงก่อนเวลาที่ระบุ
ค่าตอนเที่ยงคืนต้นวันที่ 1 จึงเป็นของวันที่ 31 สิงหาคม ส่วนฝนในชั่วโมงสุดท้ายของวันที่ 1
ต้องอ่านจากเวลา 00.00 น. ของวันที่ 2 กันยายน เมื่อขาดค่านี้ SQL จะส่งคืน `NULL`
และรายงานจะแสดงขีด (—) หากข้อมูลครบและฝนไม่ตก จึงจะแสดง 0.00 มม.

## ลองรันบนเครื่อง

ใช้ Python 3.12 จากโฟลเดอร์หลักของโปรเจกต์ ติดตั้งแพ็กเกจครั้งแรกตาม
[คู่มือเริ่มต้น](../README.md#try-it-in-one-minute) หลังจากนั้นใช้เพียง
[ไฟล์ตัวอย่าง 3 ไฟล์](../examples/2025-09-01/) โดยไม่ต้องเรียก API

**Windows PowerShell**

```powershell
.\.venv\Scripts\python.exe -m examples.verify_demo --data-dir data/demo
Invoke-Item -LiteralPath .\data\demo\reports\weather-2025-09-01.html
```

**Linux หรือ macOS เมื่อเปิดใช้ virtual environment แล้ว**

```shell
python -m examples.verify_demo --data-dir data/demo
```

เปิด `data/demo/reports/weather-2025-09-01.html` ในเบราว์เซอร์ เลือก **รายวัน**
เพื่อดูกราฟและตาราง หรือ **ย้อนหลัง 7 วัน** เพื่อดูว่าข้อมูลอุณหภูมิครบเพียง 1 จาก 7 วัน
จึงยังไม่มีอันดับรายสัปดาห์ [ตัวอย่างแบบเต็มสัปดาห์](../README.md#open-the-offline-weather-report)
ต้องดาวน์โหลดข้อมูลเพิ่ม

คำสั่งสาธิตต้องใช้โฟลเดอร์ใหม่เพื่อป้องกันการเขียนทับ ถ้ามี `data/demo` อยู่แล้ว
ให้เลือกชื่อใหม่ หรือใช้ `python -m examples.verify_demo` เพื่อทดสอบในโฟลเดอร์ชั่วคราว
ที่ระบบลบให้เมื่อจบการทำงาน

## จาก 72 แถวเหลือ 3 เมือง

เปิด `data/demo/gold/weather.duckdb` ใน DuckDB แล้วลองรัน
[คำสั่งเดียวกับที่ใช้ตรวจผล](../examples/compare_cities.sql)

```sql
SELECT
    city,
    count(*) AS hourly_rows,
    count(DISTINCT observed_at_utc) AS unique_hours,
    round(avg(temperature_2m_c), 2) AS mean_c,
    round(avg(relative_humidity_2m_pct), 2) AS mean_rh_pct
FROM silver_hourly
WHERE observed_at_local::DATE = DATE '2025-09-01'
GROUP BY city
ORDER BY mean_c DESC, city;
```

- `WHERE` เลือกวันที่ตามเวลาไทย
- `GROUP BY city` รวมข้อมูล 24 แถวของแต่ละเมืองเพื่อคำนวณค่าเฉลี่ย
- `ORDER BY mean_c DESC, city` เรียงเมืองที่ร้อนที่สุดไว้ก่อน ถ้าค่าเท่ากันให้เรียงตามชื่อเมือง
- ลองเปลี่ยน `DESC` เป็น `ASC` เชียงใหม่จะขึ้นมาอยู่แถวแรก ค่าเฉลี่ยทั้งสามเมืองยังเท่าเดิม

## ตรวจผลการรันซ้ำ

[สคริปต์สาธิต](../examples/verify_demo.py) รัน `run --sample` และ `report` สองรอบ
ในโฟลเดอร์เดียวกัน ตรวจ SQL เทียบกับผลที่คาดไว้และตารางที่บันทึกใน DuckDB
แล้วเทียบไฟล์ HTML ทั้งสองรอบทีละไบต์ เปิดบันทึกทั้งสองไฟล์ใน `data/demo/runs/` เพื่อดูรายละเอียด

| สิ่งที่ตรวจ | รอบแรก | รอบที่สอง |
| --- | --- | --- |
| Bronze | บันทึก JSON 3 ชุด | ใช้ข้อมูลเดิม 3 ชุด |
| Silver | สร้าง Parquet 3 ไฟล์ | ใช้ไฟล์เดิม 3 ไฟล์ |
| Audit | ตรวจข้อมูลรายชั่วโมงผ่านทั้ง 72 แถว | ผ่านครบอีกครั้ง |
| Gold | เขียน 3 แถวรายวันและ 3 แถวรายสัปดาห์ | ไม่มีแถวเปลี่ยนแปลง |
| Report | สร้างรายงาน HTML | เนื้อหาตรงกับรอบแรกทุกไบต์ |

เมื่อทุกรายการผ่านจะเห็น `PASS: 72 unique city-hours` ในเทอร์มินัล
[GitHub Actions](../.github/workflows/ci.yml) ใช้คำสั่งสาธิตเดียวกันบน Ubuntu ก่อนรันชุดทดสอบ

### Measured run time

On Windows 11 x64 with Python 3.12.6, DuckDB 2.0.1 and tzdata 2026.6,
the median **first build took 480.5 ms** and the median **replay took 213.2 ms**.
Each of five invocations started a new Python process and a fresh temporary
directory. Each replay used its first build's files. The timer covers the
in-process `run --sample` and `report` commands, including their writes.
It excludes interpreter startup, installation and subsequent verification queries.
These timings describe the 72-row offline sample on one machine.

## ถ้ารันไม่ผ่าน

1. เปิด JSON ล่าสุดใน `runs/` ดูชื่อขั้นตอนที่ล้มเหลว เมือง วันที่ และข้อความใน `failures`
2. ถ้าไฟล์ Bronze เสีย ให้เก็บโฟลเดอร์ของเมืองและวันที่นั้นแยกไว้ก่อนโหลดใหม่
   ถ้า Silver ขาดหรือเสีย ระบบจะสร้างไฟล์นั้นใหม่จาก Bronze ที่ผ่านการตรวจแล้ว
3. หลังแก้สาเหตุ ให้รันสองคำสั่งด้านล่างเพื่อกู้ข้อมูลในโฟลเดอร์เดิม
   ถ้าต้องการตรวจตั้งแต่ต้นอีกครั้ง ให้เริ่มเดโมในโฟลเดอร์ใหม่

```shell
python -m thai_weather run --sample --data-dir data/demo
python -m thai_weather report --date 2025-09-01 --data-dir data/demo
```

ลอง [จำลองการเขียนไฟล์ล้มเหลวแล้วกู้คืน](../README.md#restart-after-a-failure)
ด้วย `python -m examples.restart_pipeline` ในโฟลเดอร์ชั่วคราว

ข้อมูลตัวอย่างคำนวณจาก ECMWF ERA5 ผ่าน [Open-Meteo](https://open-meteo.com/en/docs/historical-weather-api)
ภายใต้ [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) ดู[ข้อจำกัดของระบบ](../README.md#operating-limits)

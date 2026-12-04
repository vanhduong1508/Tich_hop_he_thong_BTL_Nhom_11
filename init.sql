CREATE DATABASE academic_db;
CREATE DATABASE finance_db;
CREATE DATABASE notification_db;

USE academic_db;
CREATE TABLE courses(
  course_id VARCHAR(10) PRIMARY KEY, name VARCHAR(100), credits INT, capacity INT);
CREATE TABLE registrations(
  id INT AUTO_INCREMENT PRIMARY KEY,
  student_id VARCHAR(10), course_id VARCHAR(10),
  status VARCHAR(20) DEFAULT 'CONFIRMED',
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
  UNIQUE(student_id, course_id));
INSERT INTO courses VALUES
  ('IT4001','Tich hop he thong',3,50),
  ('IT4002','Lop nho (test het cho)',2,1),
  ('IT4003','Co so du lieu',3,50),
  ('IT9000','Hoc phan do tai',3,100000);

USE finance_db;
CREATE TABLE processed_events(
  event_id CHAR(36) PRIMARY KEY,
  processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE tuitions(
  id INT AUTO_INCREMENT PRIMARY KEY,
  registration_id INT UNIQUE, student_id VARCHAR(10), course_id VARCHAR(10),
  amount DECIMAL(12,0), status VARCHAR(20) DEFAULT 'UNPAID',
  correlation_id CHAR(36),
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);

USE notification_db;
CREATE TABLE notifications(
  id INT AUTO_INCREMENT PRIMARY KEY,
  tuition_id INT UNIQUE, student_id VARCHAR(10),
  message TEXT, status VARCHAR(20),
  created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP);

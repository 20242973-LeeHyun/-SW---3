import time
import random
import threading
import queue
from datetime import datetime

# 데이터베이스, 데이터프레임, 그래프를 위한 외부 패키지
import pymysql
import pandas as pd
import matplotlib.pyplot as plt

# DB 연결 정보 (사용자 환경에 맞게 비밀번호 등 수정 필요)
db_config = {
    'host': 'localhost',
    'user': 'root',
    'password': 'your_password',  # 실제 MySQL 비밀번호로 변경하세요
    'database': 'smart_farm',
    'charset': 'utf8mb4'
}

# FIFO 구조의 Queue 생성 (수행과제 3)
sensor_q = queue.Queue()


class ParmSensor:
    def __init__(self, name):
        self.name = name
        self.temp = 0
        self.light = 0
        self.humi = 0

    def set_data(self):
        # 온도 20~30, 조도 5000~10000, 습도 40~70 난수 생성
        self.temp = random.randint(20, 30)
        self.light = random.randint(5000, 10000)
        self.humi = random.randint(40, 70)

    def get_data(self):
        return self.temp, self.light, self.humi


def insert_sensor_data(sensor_name, input_time, temp, light, humi):
    """DB에 센서 데이터를 입력하는 함수"""
    try:
        conn = pymysql.connect(**db_config)
        cursor = conn.cursor()
        sql = '''
            INSERT INTO parm_data (sensor_name, input_time, temp, light, humi)
            VALUES (%s, %s, %s, %s, %s)
        '''
        cursor.execute(sql, (sensor_name, input_time, temp, light, humi))
        conn.commit()
    except Exception as e:
        print(f'DB 입력 오류: {e}')
    finally:
        if 'conn' in locals() and conn.open:
            conn.close()


def db_worker():
    """1초마다 Queue를 확인하여 데이터베이스에 입력하는 쓰레드 함수"""
    while True:
        if not sensor_q.empty():
            data = sensor_q.get()
            sensor_name, input_time, temp, light, humi = data
            
            # DB 입력 함수 호출
            insert_sensor_data(sensor_name, input_time, temp, light, humi)
            
            # 큐 처리 완료 신호
            sensor_q.task_done()
        
        # 1초 대기
        time.sleep(1)


def sensor_worker(sensor):
    """10초 단위로 센서 데이터를 생성하고 출력 및 Queue에 삽입하는 쓰레드 함수"""
    while True:
        sensor.set_data()
        temp, light, humi = sensor.get_data()
        now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

        # 화면 출력 요구사항 포맷 준수
        print(f'{now} {sensor.name} — temp {temp:02d}, light {light:04d}, humi {humi:02d}')

        # 큐에 데이터 저장 (DB로 직접 넣지 않음)
        sensor_q.put((sensor.name, now, temp, light, humi))

        # 10초 대기
        time.sleep(10)


def get_sensor_data():
    """DB에서 데이터를 가져와 분석 및 시각화를 수행하는 함수 (수행과제 3 & 보너스)"""
    try:
        conn = pymysql.connect(**db_config)
        sql = 'SELECT * FROM parm_data'
        
        # 데이터를 DataFrame으로 바로 읽어오기
        df = pd.read_sql(sql, conn)
        
        if df.empty:
            print('데이터베이스에 데이터가 없습니다.')
            return

        # 시간을 datetime 객체로 변환하고 인덱스로 설정
        df['input_time'] = pd.to_datetime(df['input_time'])
        df.set_index('input_time', inplace=True)

        # 1. 보너스 과제: 센서별 데이터 수 및 시간대별 평균 데이터 출력 (5분 단위)
        print('\n--- 센서별 5분 단위 평균 데이터 ---')
        grouped_df = df.groupby('sensor_name').resample('5T').mean(numeric_only=True)
        print(grouped_df)

        # 2. 센서별로 시간별 온도 평균 그래프 그리기
        plt.figure(figsize=(12, 6))
        
        for sensor_name, group in df.groupby('sensor_name'):
            # 1시간 단위 평균 (H), 시연을 위해 1분 단위(T)로 변경해서 확인하셔도 됩니다.
            hourly_avg = group.resample('1T').mean(numeric_only=True) 
            
            plt.plot(hourly_avg.index, hourly_avg['temp'], label=sensor_name, marker='o')

            # 보너스 과제: 습도가 90%가 넘는 포인트 마다 빨간색 표시
            # (난수 생성 조건이 40~70이므로 기본 동작에서는 표시되지 않지만 로직은 구현)
            high_humi = hourly_avg[hourly_avg['humi'] > 90]
            if not high_humi.empty:
                plt.scatter(high_humi.index, high_humi['temp'], color='red', s=100, zorder=5)

        plt.title('Average Temperature by Sensor over Time')
        plt.xlabel('Time')
        plt.ylabel('Temperature')
        plt.legend()
        plt.grid(True)
        plt.show()

    except Exception as e:
        print(f'데이터 조회 오류: {e}')
    finally:
        if 'conn' in locals() and conn.open:
            conn.close()


if __name__ == '__main__':
    # 5개의 센서 인스턴스 생성
    sensors = [ParmSensor(f'Parm{i}') for i in range(1, 6)]

    # DB 큐 처리 쓰레드 시작 (데몬 쓰레드로 설정하여 메인 프로그램 종료 시 함께 종료)
    db_thread = threading.Thread(target=db_worker, daemon=True)
    db_thread.start()

    # 센서 쓰레드 5개 시작
    sensor_threads = []
    for sensor in sensors:
        t = threading.Thread(target=sensor_worker, args=(sensor,), daemon=True)
        t.start()
        sensor_threads.append(t)

    print('스마트 팜 센서 시스템이 가동되었습니다. (종료하려면 Ctrl+C)')

    try:
        # 데이터가 충분히 쌓일 때까지 메인 쓰레드 유지 (예: 2분간 수집 후 시각화)
        # 실제 환경에서는 무한 루프로 두거나 특정 이벤트 발생 시 get_sensor_data()를 호출합니다.
        time.sleep(120) 
        
        print('\n데이터 수집을 완료하고 시각화를 진행합니다.')
        get_sensor_data()

    except KeyboardInterrupt:
        print('\n프로그램을 종료합니다.')

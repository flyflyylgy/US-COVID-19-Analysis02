import csv
from collections import defaultdict
from datetime import datetime


def filter_and_analyze_data():
    # 定义日期范围
    start_date = datetime.strptime("2020/1/21", "%Y/%m/%d")
    end_date = datetime.strptime("2020/4/15", "%Y/%m/%d")

    # 初始化统计数据
    national_cases = 0
    national_deaths = 0
    state_stats = defaultdict(lambda: {'cases': 0, 'deaths': 0})

    # 读取原始文件并处理
    with open('us-counties.txt', 'r') as infile:
        # 准备输出文件
        with open('filtered_us-counties_2020-01-21_to_2020-04-15.txt', 'w', newline='') as outfile:
            writer = csv.writer(outfile, delimiter='\t')

            for line in infile:
                # 跳过空行
                if not line.strip():
                    continue

                parts = line.strip().split('\t')
                if len(parts) != 5:
                    continue

                date_str, county, state, cases_str, deaths_str = parts

                try:
                    date = datetime.strptime(date_str, "%Y/%m/%d")
                    cases = int(cases_str)
                    deaths = int(deaths_str)
                except ValueError:
                    continue

                # 检查日期是否在范围内
                if start_date <= date <= end_date:
                    # 写入筛选后的数据（确保不有空行）
                    writer.writerow([date_str, county, state, cases, deaths])

                    # 更新全国统计
                    national_cases += cases
                    national_deaths += deaths

                    # 更新各州统计
                    state_stats[state]['cases'] += cases
                    state_stats[state]['deaths'] += deaths

    # 写入统计结果
    with open('covid_stats_2020-01-21_to_2020-04-15.txt', 'w') as stats_file:
        stats_file.write("全国统计数据 (2020/1/21 - 2020/4/15):\n")
        stats_file.write(f"确诊总人数: {national_cases}\n")
        stats_file.write(f"死亡总人数: {national_deaths}\n\n")

        stats_file.write("各州统计数据:\n")
        stats_file.write("州名\t确诊人数\t死亡人数\n")
        for state, stats in sorted(state_stats.items()):
            stats_file.write(f"{state}\t{stats['cases']}\t{stats['deaths']}\n")


if __name__ == "__main__":
    filter_and_analyze_data()
    print("数据处理完成！已生成两个输出文件：")
    print("1. filtered_us-counties_2020-01-21_to_2020-04-15.txt")
    print("2. covid_stats_2020-01-21_to_2020-04-15.txt")
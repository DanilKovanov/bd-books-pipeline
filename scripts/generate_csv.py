import os
import csv
import random
import uuid
import datetime
from pathlib import Path
import time
import pandas as pd
import numpy as np

REPO_ROOT = Path(__file__).resolve().parent.parent
INBOX = REPO_ROOT / "data" / "inbox"


def load_real_data(source_csv, sample_size=None):
    """Загружает реальные данные из CSV файла"""
    print(f"Loading real data from {source_csv}...")
    
    try:
        # Используем pandas для удобной выборки
        df = pd.read_csv(source_csv, nrows=sample_size)
        print(f"Loaded {len(df)} rows from real data")
        
        # Проверяем необходимые колонки
        required_columns = ['Id', 'Title', 'User_id', 'review/score']
        missing_columns = [col for col in required_columns if col not in df.columns]
        
        if missing_columns:
            print(f"Warning: Missing columns in real data: {missing_columns}")
            print("Using fallback generation...")
            return None
        
        return df
    
    except Exception as e:
        print(f"Error loading real data: {e}")
        return None

def generate_from_real_data(real_df, output_path, num_ratings=1000, append=False, variation=0.3):
    """Генерирует CSV файл на основе реальных данных с добавлением вариаций"""
    
    print(f"Generating {num_ratings} ratings from real data...")
    
    # Если реальных данных нет или мало, используем fallback
    if real_df is None or len(real_df) < 10:
        print("Not enough real data, using fallback generation...")
        return generate_fallback_data(output_path, num_ratings, append)
    
    # Выбираем случайные строки из реальных данных
    if num_ratings > len(real_df):
        # Если нужно больше данных чем есть, используем повторную выборку
        sample_df = real_df.sample(n=num_ratings, replace=True)
    else:
        sample_df = real_df.sample(n=num_ratings, replace=False)
    
    rows = []
    
    for i, (_, row) in enumerate(sample_df.iterrows()):
        # Базовые данные из реальной строки
        book_id = str(row.get('Id', f"book_{random.randint(1000, 9999)}"))
        book_title = str(row.get('Title', f"Book {random.randint(1, 1000)}"))
        user_id = str(row.get('User_id', f"user_{random.randint(1000, 9999)}"))
        
        # Берем реальную оценку или генерируем
        if 'review/score' in row and not pd.isna(row['review/score']):
            rating = float(row['review/score'])
        
        # Другие поля с вариациями
        price = round(random.uniform(5.0, 50.0), 2)
        
        # Временная метка - случайная дата в последние 2 года
        days_ago = random.randint(0, 730)
        review_time = int((datetime.datetime.now() - datetime.timedelta(days=days_ago)).timestamp())
        
        # Полезность отзыва
        helpful_votes = random.randint(0, 20)
        total_votes = max(helpful_votes, random.randint(1, 25))
        helpfulness = f"{helpful_votes}/{total_votes}"
        
        # Случайные имена пользователей
        profile_names = ["Book Lover", "Avid Reader", "Literary Critic", "Bibliophile", 
                        "Night Reader", "Coffee & Books", "Page Turner", "Story Seeker"]
        profile_name = random.choice(profile_names)
        
        # Случайные обзоры
        summaries = [
            "Great book!", "Highly recommend", "Interesting read", "Could be better",
            "Not my favorite", "Loved it!", "Disappointing", "Life-changing",
            "Couldn't put it down", "Slow start but great finish"
        ]
        
        review_texts = [
            "This book was absolutely fantastic. The characters were well-developed and the plot kept me engaged from start to finish.",
            "A decent read, but I expected more based on the reviews. Some parts felt slow.",
            "One of the best books I've read this year. The author's writing style is captivating.",
            "The story had potential but fell flat in the second half. Ending was disappointing.",
            "Couldn't put it down! Finished it in one sitting.",
            "Classic literature at its finest. A must-read for everyone.",
            "The character development was exceptional. Felt like I knew them personally.",
            "Interesting concept but poor execution. Would not recommend.",
            "Perfect for a rainy day. Cozy and heartwarming.",
            "More philosophical than I expected, but in a good way."
        ]
        
        review_summary = random.choice(summaries)
        review_text = random.choice(review_texts)
        
        # Создаем новую запись
        rows.append({
            "Id": book_id if random.random() > 0.1 else str(uuid.uuid4()),  # 10% новых книг
            "Title": book_title,
            "Price": price,
            "User_id": user_id if random.random() > 0.2 else f"new_user_{random.randint(10000, 99999)}",  # 20% новых пользователей
            "profileName": profile_name,
            "review/helpfulness": helpfulness,
            "review/score": rating,
            "review/time": review_time,
            "review/summary": review_summary,
            "review/text": review_text
        })
        
        # Прогресс
        if (i + 1) % 100 == 0:
            print(f"Generated {i + 1}/{num_ratings} ratings...")
    
    # Записываем в CSV
    mode = 'a' if append and os.path.exists(output_path) else 'w'
    with open(output_path, mode, newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        if mode == 'w':
            writer.writeheader()
        writer.writerows(rows)
    
    print(f"✅ Generated {num_ratings} ratings in {output_path}")
    return num_ratings

def generate_fallback_data(output_path, num_ratings=1000, append=False):
    """Fallback генерация если нет реальных данных"""
    print("Using fallback data generation...")
    
    # База книг для генерации (из популярных книг)
    books = [
        "The Great Gatsby", "1984", "To Kill a Mockingbird", 
        "Pride and Prejudice", "The Catcher in the Rye", 
        "The Hobbit", "Fahrenheit 451", "Brave New World",
        "Crime and Punishment", "The Brothers Karamazov",
        "War and Peace", "Anna Karenina", "Moby Dick",
        "Ulysses", "The Odyssey", "Don Quixote",
        "One Hundred Years of Solitude", "The Divine Comedy",
        "The Count of Monte Cristo", "Les Misérables"
    ]
    
    # Генератор пользователей
    user_prefixes = ["user", "reader", "bookworm", "reviewer", "bibliophile"]
    
    rows = []
    for i in range(num_ratings):
        user_id = f"{random.choice(user_prefixes)}_{random.randint(1000, 9999)}"
        book_title = random.choice(books)
        rating = random.randint(1, 5)
        price = round(random.uniform(5.0, 50.0), 2)
        review_time = int((datetime.datetime.now() - datetime.timedelta(
            days=random.randint(0, 365)
        )).timestamp())
        
        helpfulness = f"{random.randint(0, 10)}/{random.randint(1, 15)}"
        summaries = ["Great book!", "Highly recommend", "Interesting read", 
                    "Could be better", "Not my favorite", "Loved it!"]
        review_summary = random.choice(summaries)
        
        review_texts = [
            f"This book was absolutely fantastic. The characters were well-developed and the plot kept me engaged from start to finish.",
            f"A decent read, but I expected more based on the reviews. Some parts felt slow.",
            f"One of the best books I've read this year. The author's writing style is captivating.",
            f"The story had potential but fell flat in the second half. Ending was disappointing.",
            f"Couldn't put it down! Finished it in one sitting.",
            f"Classic literature at its finest. A must-read for everyone."
        ]
        review_text = random.choice(review_texts)
        
        rows.append({
            "Id": str(uuid.uuid4()),
            "Title": book_title,
            "Price": price,
            "User_id": user_id,
            "profileName": f"Reader_{random.randint(100, 999)}",
            "review/helpfulness": helpfulness,
            "review/score": rating,
            "review/time": review_time,
            "review/summary": review_summary,
            "review/text": review_text
        })
    
    # Записываем в CSV
    mode = 'a' if append and os.path.exists(output_path) else 'w'
    with open(output_path, mode, newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        if mode == 'w':
            writer.writeheader()
        writer.writerows(rows)
    
    print(f"✅ Generated {num_ratings} fallback ratings in {output_path}")
    return num_ratings

def generate_continuous_real_data(source_csv, inbox_dir, interval_seconds=30, 
                                 min_ratings=50, max_ratings=200):
    """Непрерывно генерирует CSV файлы из реальных данных"""
    
    inbox_path = Path(inbox_dir)
    inbox_path.mkdir(parents=True, exist_ok=True)
    
    # Загружаем реальные данные один раз
    print(f"Loading real data from {source_csv}...")
    real_df = load_real_data(source_csv, sample_size=10000)  # Загружаем до 10к строк для выборки
    
    if real_df is None or len(real_df) < 10:
        print("Warning: Could not load enough real data. Using fallback generation.")
        real_df = None
    
    batch_num = 1
    total_ratings = 0
    
    print(f"\nStarting continuous CSV generation in {inbox_dir}")
    print(f"Interval: {interval_seconds} seconds")
    print(f"Using real data: {'Yes' if real_df is not None else 'No (fallback)'}")
    
    try:
        while True:
            # Определяем размер батча
            num_ratings = random.randint(min_ratings, max_ratings)
            
            # Имя файла с timestamp
            timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
            filename = f"Books_rating_batch_{batch_num}_{timestamp}.csv"
            filepath = inbox_path / filename
            
            # Генерируем данные
            generated = generate_from_real_data(real_df, filepath, num_ratings)
            total_ratings += generated
            
            print(f"Batch {batch_num}: Generated {generated} ratings "
                  f"(Total: {total_ratings})")
            
            batch_num += 1
            time.sleep(interval_seconds)
            
    except KeyboardInterrupt:
        print(f"\nStopped generation. Total ratings generated: {total_ratings}")

if __name__ == "__main__":
    import argparse
    
    parser = argparse.ArgumentParser(description="Generate book rating CSV files from real data")
    parser.add_argument("--source-csv", default="data/original/Books_rating.csv",
                       help="Path to original Books_rating.csv file")
    parser.add_argument("--inbox-dir", default=INBOX, 
                       help="Directory to output CSV files")
    parser.add_argument("--interval", type=int, default=300,
                       help="Interval between batches in seconds")
    parser.add_argument("--min-ratings", type=int, default=50,
                       help="Minimum ratings per batch")
    parser.add_argument("--max-ratings", type=int, default=200,
                       help="Maximum ratings per batch")
    parser.add_argument("--single-batch", type=int, default=None,
                       help="Generate a single batch with N ratings")
    parser.add_argument("--output-file", type=str, default=None,
                       help="Output file name for single batch")
    
    args = parser.parse_args()
    
    # Проверяем существование исходного файла
    source_path = Path(args.source_csv)
    if not source_path.exists():
        print(f"Warning: Source file {args.source_csv} not found.")
        print("Will use fallback data generation.")
        real_df = None
    else:
        real_df = load_real_data(args.source_csv)
    
    if args.single_batch:
        # Одиночный батч
        if args.output_file:
            filename = args.output_file
        else:
            timestamp = datetime.datetime.now().strftime('%Y%m%d_%H%M%S')
            filename = f"Books_rating_{timestamp}.csv"
        
        filepath = Path(args.inbox_dir) / filename
        generate_from_real_data(real_df, filepath, args.single_batch)
    else:
        # Непрерывная генерация
        generate_continuous_real_data(
            args.source_csv,
            args.inbox_dir,
            args.interval,
            args.min_ratings,
            args.max_ratings
        )
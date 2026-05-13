using System.Diagnostics;
using System.Reactive;
using System.Reactive.Concurrency;
using System.Reactive.Linq;
using System.Reactive.Subjects;

namespace Lab7PD;

public enum Status { Delivered, Pending, Cancelled }
public record Order(string Id, Status Status, double Amount);
public record Product(string Name, double PriceUsd);
public record FoodOrder(string OrderId, List<string> Items);
public record ServiceCall(string ServiceName, int DelayMs);

public static class Program
{
    public static async Task Main()
    {
        Console.OutputEncoding = System.Text.Encoding.UTF8;

        Task1_1();
        Task1_2();
        Task2_1();
        await Task2_2();
        Task3_1();
        await Task3_2();
        Task4_1();
        Task4_2();
        await Task5_1();
        await Task5_2();
        await Task6_1();
        Task6_2();
        Task7_1();
        await Task7_2();
    }

    private static void Task1_1()
    {
        Console.WriteLine("=== 1.1. Рефакторинг: Імперативний -> Функціональний стиль ===");
        var orders = new List<Order>
        {
            new("O-001", Status.Delivered, 1500.00),
            new("O-002", Status.Pending, 300.00),
            new("O-003", Status.Cancelled, 75.00),
            new("O-004", Status.Delivered, 2200.00),
            new("O-005", Status.Pending, 450.00),
            new("O-006", Status.Delivered, 980.00)
        };

        var delivered = orders.Where(o => o.Status == Status.Delivered).ToList();
        Console.WriteLine($"Виконаних замовлень: {delivered.Count}");
        Console.WriteLine($"Загальна сума: {delivered.Sum(o => o.Amount)}\n");
    }

    private static void Task1_2()
    {
        Console.WriteLine("=== 1.2. Порівняння підходів ===");
        var cities = new List<string>
        {
            "Київ", "Харків", "Одеса", "Дніпро", "Запоріжжя",
            "Кривий Ріг", "Миколаїв", "Херсон", "Кропивницький",
            "Черкаси", "Суми", "Хмельницький", "Чернівці", "Каховка"
        };

        Console.WriteLine("Імперативний результат:");
        var imperativeList = new List<string>();
        foreach (var city in cities)
        {
            if (city.StartsWith("К"))
            {
                imperativeList.Add(city.ToUpper());
            }
        }
        imperativeList.Sort();
        foreach (var city in imperativeList) Console.WriteLine(city);

        Console.WriteLine("\nФункціональний результат:");
        var functionalList = cities
            .Where(c => c.StartsWith("К"))
            .Select(c => c.ToUpper())
            .OrderBy(c => c)
            .ToList();
        functionalList.ForEach(Console.WriteLine);

        Console.WriteLine("\nРеактивний результат:");
        cities.ToObservable()
            .Where(c => c.StartsWith("К"))
            .Select(c => c.ToUpper())
            .ToList()
            .Select(list => list.OrderBy(c => c).ToList())
            .Subscribe(list => list.ForEach(Console.WriteLine));

        Console.WriteLine();
    }

    private static void Task2_1()
    {
        Console.WriteLine("=== 2.1. Перший Observable ===");
        var steps = new[]
        {
            "Вставте картку",
            "Введіть PIN-код",
            "Оберіть суму: 500 грн",
            "Видача готівки...",
            "Дякуємо! Заберіть картку"
        };

        Console.WriteLine("[БАНКОМАТ] Сесію розпочато");
        steps.ToObservable().Subscribe(
            onNext: step => Console.WriteLine($">> {step}"),
            onError: err => Console.WriteLine($"[БАНКОМАТ] Помилка: {err.Message}"),
            onCompleted: () => Console.WriteLine("[БАНКОМАТ] Сесію завершено")
        );
        Console.WriteLine();
    }

    private static async Task Task2_2()
    {
        Console.WriteLine("=== 2.2. Холодний vs Гарячий Observable ===");
        var matches = new[]
        {
            "Динамо 2:1 Шахтар", "Шахтар 3:0 Металіст",
            "Ворскла 1:1 Зоря", "Дніпро 2:0 Рух", "Колос 0:0 Минай"
        };

        var cold = matches.ToObservable()
            .Zip(Observable.Interval(TimeSpan.FromMilliseconds(500)), (m, _) => m);

        var hot = cold.Publish();
        hot.Connect();

        hot.Subscribe(m => Console.WriteLine($"[Підписник 1] Отримав: {m}"));
        await Task.Delay(1200);

        hot.Subscribe(m => Console.WriteLine($"[Підписник 2] Отримав: {m}"));
        await Task.Delay(2000);
        Console.WriteLine();
    }

    private static void Task3_1()
    {
        Console.WriteLine("=== 3.1. map() та filter() ===");
        var products = new List<Product>
        {
            new("Навушники Sony", 49.99),
            new("Клавіатура Logitech", 129.00),
            new("Монітор LG 27\"", 399.00),
            new("USB-хаб Anker", 35.00),
            new("Веб-камера Logitech", 149.00),
            new("Килимок для миші", 18.00),
            new("SSD Samsung 1TB", 110.00)
        };

        products.ToObservable()
            .Where(p => p.PriceUsd > 100)
            .Select(p => new { p.Name, PriceUah = p.PriceUsd * 41.5 })
            .Select(p => $"{p.Name} - {p.PriceUah:F2} грн (є в наявності)")
            .Subscribe(Console.WriteLine);
        Console.WriteLine();
    }

    private static async Task Task3_2()
    {
        Console.WriteLine("=== 3.2. flatMap() та concatMap() ===");
        var orders = new List<FoodOrder>
        {
            new("ZAM-01", new List<string>{"Піца Маргарита", "Кола 0.5л"}),
            new("ZAM-02", new List<string>{"Борщ", "Вареники", "Компот"}),
            new("ZAM-03", new List<string>{"Суші-сет 20шт", "Місо-суп"})
        };

        Console.WriteLine("Частина А (FlatMap / SelectMany):");
        orders.ToObservable()
            .SelectMany(o => o.Items)
            .Subscribe(item => Console.WriteLine($">> {item}"));

        Console.WriteLine("\nЧастина В (ConcatMap з затримкою):");
        orders.ToObservable()
            .Select(o => Observable.Timer(TimeSpan.FromMilliseconds(500)).SelectMany(_ => o.Items))
            .Concat()
            .Subscribe(item => Console.WriteLine($">> {item}"));

        await Task.Delay(2000);
        Console.WriteLine();
    }

    private static void Task4_1()
    {
        Console.WriteLine("=== 4.1. Single (Альтернатива в Rx.NET) ===");
        IObservable<string> GetUserById(int id) => id > 0
            ? Observable.Return($"Користувач #{id}: Іван Франко")
            : Observable.Throw<string>(new ArgumentException("ID не може бути від'ємним або нульовим"));

        GetUserById(42).Subscribe(
            res => Console.WriteLine($"(+) Знайдено: {res}"),
            err => Console.WriteLine($"(-) Помилка: {err.Message}")
        );

        GetUserById(-1).Subscribe(
            res => Console.WriteLine($"(+) Знайдено: {res}"),
            err => Console.WriteLine($"(-) Помилка: {err.Message}")
        );
        Console.WriteLine();
    }

    private static void Task4_2()
    {
        Console.WriteLine("=== 4.2. Maybe та Completable (Альтернативи в Rx.NET) ===");
        IObservable<string> FindInCache(string key) => key switch
        {
            "user:1" => Observable.Return("{'name': 'Леся', 'age':28}"),
            "user:2" => Observable.Empty<string>(),
            _ => Observable.Throw<string>(new Exception("Redis недоступний"))
        };

        void TestCache(string key)
        {
            FindInCache(key)
                .DefaultIfEmpty("Завантажено з БД")
                .Subscribe(
                    res => Console.WriteLine(res == "Завантажено з БД" ? $"[КЕШ (-)] Кеш-міс. Значення: {res}" : $"[КЕШ (+)] Знайдено: {res}"),
                    err => Console.WriteLine($"[КЕШ (!)] Помилка: {err.Message}")
                );
        }

        TestCache("user:1");
        TestCache("user:2");
        TestCache("user:error");

        IObservable<Unit> ValidateInput() => Observable.Return(Unit.Default).Do(_ => Console.WriteLine("\n[ПОШУК] Перевірка даних...\n(+) Дані валідні"));
        IObservable<Unit> SaveToDatabase() => Observable.Return(Unit.Default).Do(_ => Console.WriteLine("[DB] Збереження в БД...\n(+) Збережено"));
        IObservable<string> GenerateToken() => Observable.Return("eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.demo");

        ValidateInput()
            .SelectMany(_ => SaveToDatabase())
            .SelectMany(_ => GenerateToken())
            .Subscribe(
                token => Console.WriteLine($"[ТОКЕН] Токен: {token}\n(+) Реєстрацію завершено успішно!"),
                err => Console.WriteLine($"Помилка реєстрації: {err.Message}")
            );
        Console.WriteLine();
    }

    private static async Task Task5_1()
    {
        Console.WriteLine("=== 5.1. subscribeOn() та observeOn() ===");
        var images = new[] { "photo_1.jpg", "photo_2.jpg", "photo_3.jpg" };

        var observable = images.ToObservable()
            .SubscribeOn(TaskPoolScheduler.Default)
            .Do(img =>
            {
                Thread.Sleep(1000);
                Console.WriteLine($"[{Thread.CurrentThread.ManagedThreadId}] [ЗАВАНТ] Завантаження: {img}");
            })
            .ObserveOn(NewThreadScheduler.Default)
            .Do(img =>
            {
                Thread.Sleep(500);
                Console.WriteLine($"[{Thread.CurrentThread.ManagedThreadId}] [СТИСК] Стиснення: {img}");
            })
            .ObserveOn(CurrentThreadScheduler.Instance)
            .Do(img => Console.WriteLine($"[{Thread.CurrentThread.ManagedThreadId}] [ФОТО] Відображення: {img}"));

        observable.Wait();
        Console.WriteLine();
    }

    private static async Task Task5_2()
    {
        Console.WriteLine("=== 5.2. Паралельна обробка через flatMap ===");
        var services = new List<ServiceCall>
        {
            new("UserService", 800),
            new("OrderService", 1200),
            new("RecommendationService", 600)
        };

        var sw = Stopwatch.StartNew();
        services.ToObservable()
            .Select(s => Observable.FromAsync(async () => { await Task.Delay(s.DelayMs); return s.ServiceName; }))
            .Concat()
            .Wait();
        Console.WriteLine($"Загальний час (послідовно): ~{sw.ElapsedMilliseconds} мс");

        sw.Restart();
        services.ToObservable()
            .SelectMany(s => Observable.FromAsync(async () => { await Task.Delay(s.DelayMs); return s.ServiceName; }))
            .Wait();
        Console.WriteLine($"Загальний час (паралельно): ~{sw.ElapsedMilliseconds} мс");
        Console.WriteLine();
    }

    private static async Task Task6_1()
    {
        Console.WriteLine("=== 6.1. debounce() - Пошуковий рядок ===");
        var inputs = new[] { "К", "Ки", "Киї", "Київ", "Київ", "Київ К", "Київ Ки" };
        var delays = new[] { 50, 80, 120, 100, 400, 60, 350 };

        var keystrokes = new Subject<string>();
        keystrokes
            .Throttle(TimeSpan.FromMilliseconds(300))
            .Subscribe(query => Console.WriteLine($"[ПОШУК] Запит до API: \"{query}\""));

        for (int i = 0; i < inputs.Length; i++)
        {
            keystrokes.OnNext(inputs[i]);
            await Task.Delay(delays[i]);
        }
        keystrokes.OnCompleted();
        Console.WriteLine();
    }

    private static void Task6_2()
    {
        Console.WriteLine("=== 6.2. Flowable та Backpressure (Альтернативи в Rx.NET) ===");
        var events = new[]
        {
            "LOGIN:user1", "CLICK:btn_buy", "VIEW:product_42", "LOGIN:user2", "LOGOUT:user1",
            "CLICK:btn_cart", "VIEW:product_7", "LOGIN:user3", "CLICK:btn_pay", "LOGOUT:user2",
            "LOGIN:user4", "VIEW:product_1"
        };

        int batchCount = 1;
        events.ToObservable()
            .Buffer(5)
            .Subscribe(
                batch => Console.WriteLine($"[DB] Batch INSERT #{batchCount++}: [{string.Join(", ", batch)}]"),
                () => Console.WriteLine($"(+) Збережено подій: {events.Length}")
            );

        int processed = 0;
        int totalEmitted = 1000;

        var fastProducer = Observable.Range(1, totalEmitted);
        fastProducer
            .Sample(TimeSpan.FromMilliseconds(10))
            .Subscribe(
                onNext: _ => { Thread.Sleep(10); processed++; },
                onCompleted: () =>
                {
                    Console.WriteLine($"[ЗВІТ] Оброблено: ~{processed}");
                    Console.WriteLine($"[ЗВІТ] Відкинуто: ~{totalEmitted - processed}");
                }
            );
        Console.WriteLine();
    }

    private static void Task7_1()
    {
        Console.WriteLine("=== 7.1. onErrorReturn та onErrorResumeNext ===");
        var currencyService = Observable.Create<string>(emitter =>
        {
            emitter.OnNext("USD -> UAH: 41.50");
            emitter.OnNext("EUR -> UAH: 44.20");
            emitter.OnError(new Exception("Сервіс тимчасово недоступний"));
            return () => { };
        });

        Console.WriteLine("Сценарій А (onErrorReturn):");
        currencyService
            .Catch(Observable.Return("Використовується кешований курс: USD -> UAH: 41.00"))
            .Subscribe(Console.WriteLine);

        Console.WriteLine("\nСценарій В (onErrorResumeNext):");
        currencyService
            .Catch(Observable.Return("JPY -> UAH: 0.27").Concat(Observable.Return("PLN -> UAH: 10.30")))
            .Subscribe(Console.WriteLine);
        Console.WriteLine();
    }

    private static async Task Task7_2()
    {
        Console.WriteLine("=== 7.2. retry() з експоненційним backoff ===");
        int attemptCount = 0;

        var unstableApiCall = Observable.Create<string>(emitter =>
        {
            int attempt = Interlocked.Increment(ref attemptCount);
            Console.WriteLine($"[ПОВТОР] Спроба #{attempt}");

            if (attempt < 4)
                emitter.OnError(new Exception("Connection timeout"));
            else
            {
                emitter.OnNext("(+) Відповідь API: {status: 'ok', data: [...]}");
                emitter.OnCompleted();
            }
            return () => { };
        });

        var result = unstableApiCall.RetryWhen(errors => errors
            .Zip(Observable.Range(1, 5), (err, attempt) => new { err, attempt })
            .SelectMany(x =>
            {
                if (x.attempt >= 4) return Observable.Throw<long>(x.err);
                int delay = (int)Math.Pow(2, x.attempt - 1);
                Console.WriteLine($"Очікуємо {delay} сек перед повтором...");
                return Observable.Timer(TimeSpan.FromSeconds(delay));
            })
        );

        result.Subscribe(
            onNext: Console.WriteLine,
            onError: err => Console.WriteLine(err.Message)
        );

        await Task.Delay(8000);
    }
}
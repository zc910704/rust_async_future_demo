use {
    futures::{
        future::{BoxFuture, FutureExt},
        task::{ArcWake, waker_ref},
    },
    std::{
        future::Future,
        sync::mpsc::{Receiver, SyncSender, sync_channel},
        sync::{Arc, Mutex},
        task::{Context, Poll},
        thread,
        time::Duration,
    },
    // 引入之前实现的定时器模块
    timer_future::TimerFuture,
};

/// 一个Future，它可以调度自己(将自己放入任务通道中)，然后等待执行器去`poll`
struct Task {
    /// 进行中的Future，在未来的某个时间点会被完成
    ///
    /// 按理来说`Mutex`在这里是多余的，因为我们只有一个线程来执行任务。但是由于
    /// Rust并不聪明，它无法知道`Future`只会在一个线程内被修改，并不会被跨线程修改。因此
    /// 我们需要使用`Mutex`来满足这个笨笨的编译器对线程安全的执着。
    ///
    /// 如果是生产级的执行器实现，不会使用`Mutex`，因为会带来性能上的开销，取而代之的是使用`UnsafeCell`
    future: Mutex<Option<BoxFuture<'static, ()>>>,

    /// 可以将该任务自身放回到任务通道中，等待执行器的poll
    task_sender: SyncSender<Arc<Task>>,
}

impl ArcWake for Task {
    // 被waker.wake()调用
    // 会将任务重新放入任务通道中，等待执行器再次poll它
    fn wake_by_ref(arc_self: &Arc<Self>) {
        let cloned = arc_self.clone();
        arc_self
            .task_sender
            .send(cloned)
            .expect("too many tasks queued");
    }
}

/// 任务执行器，负责从通道中接收任务然后执行
struct Executor {
    ready_queue: Receiver<Arc<Task>>,
}

impl Executor {
    fn run(&self) {
        while let Ok(task) = self.ready_queue.recv() {
            // 尝试获取任务的`future`
            let mut future_slot = task.future.lock().unwrap();
            // 这里的.take()取走了`Option`中的`Future`，并将`Option`置为`None`
            if let Some(mut future) = future_slot.take() {
                println!("task {:p}  handle loop begin!", &future);
                // 创建一个`Waker`，用来唤醒当前任务
                let waker = waker_ref(&task);
                let context = &mut Context::from_waker(&*waker);
                // `poll`当前任务的`future`
                match future.as_mut().poll(context) {
                    Poll::Pending => {
                        // 如果没有完成，就把它放回任务中
                        *future_slot = Some(future);
                    }
                    Poll::Ready(()) => {
                        println!(" {:p}  task done!", &future);
                        // 任务已经完成，`future`被丢弃
                    }
                }
                println!(" match future.as_mut().poll(context) done!");
            }
            println!("if let Some(mut future) = future_slot.take() done!");
        }
    }
}

/// `Spawner`负责创建新的`Future`然后将它发送到任务通道中
#[derive(Clone)]
struct Spawner {
    task_sender: SyncSender<Arc<Task>>,
}

impl Spawner {
    fn spawn<F>(&self, future: F)
    where
        F: Future<Output = ()> + 'static + Send,
    {
        // 这里1是为了擦除具体的 Future 类型，使得不同类型的 Future 可以统一用 dyn Future trait 对象表示
        // 2.是为了返回 Pin<Box<...>>， future.boxed() 其实是 Box::pin(future) 的简化写法（本质上等价），
        // 专门用于将 Future 转换为 Pin<Box<dyn Future>>，以满足 poll 方法对 Pin 的要求。
        // Box::pin(future)实际上是Box::new(future).into()的简化写法。
        let future = future.boxed();
        // 这里的task持有了task_sender的克隆 引用计数+1变为2
        let task = Arc::new(Task {
            future: Mutex::new(Some(future)),
            task_sender: self.task_sender.clone(),
        });
        self.task_sender.send(task).expect("too many tasks queued");
    }
}

/// 创建一个执行器和对应的任务生成器
fn new_executor_and_spawner() -> (Executor, Spawner) {
    // 创建一个有界通道，最多允许队列中有100个任务
    // task_sender的引用计数初始化为1
    let (task_sender, ready_queue) = sync_channel(100);
    // 这里标了类型，所以上一句编译器可以推导出task_sender和ready_queue的类型
    (Executor { ready_queue }, Spawner { task_sender })
}

fn main() {
    let (executor, spawner) = new_executor_and_spawner();

    // 生成一个任务
    spawner.spawn(async {
        println!("main async howdy!");
        let duration = Duration::new(2, 0);
        // 创建定时器Future，并等待它完成
        // 使用thread::spawn 或 tokio::spawn 类似于Task.Run在C#中
        // 这里等于C#中 Task.Delay(2)的异步Task
        // 这里会在TimerFuture::new函数中调用waker.wake()，最终调用wake_by_ref函数，将任务发送到任务队列中
        // await这里会执行TimerFuture中的poll函数
        TimerFuture::new(duration).await;
        println!("main async done!");
    });

    // drop掉任务，这样执行器就知道任务已经完成，不会再有新的任务进来
    // 这里的task_sender的引用-1，减少到0时就会关闭通道
    drop(spawner);

    // 运行执行器直到任务队列为空
    // 任务运行后，会先打印`howdy!`, 暂停2秒，接着打印 `done!`
    executor.run();
    println!("executor.run() done!");
    thread::sleep(Duration::new(3, 0));
}

// async fn main_async() {
//     // 这个函数是为了演示如何在异步环境中使用定时器Future
//     let future = async {
//         println!("howdy!");
//         TimerFuture::new(Duration::new(2, 0)).await;
//         println!("done!");
//     };
// }

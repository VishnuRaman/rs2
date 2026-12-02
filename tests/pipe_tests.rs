use futures_util::stream::StreamExt;
use rs2_stream::pipe;
use rs2_stream::pipe::*;
use rs2_stream::rs2::*;
use tokio::runtime::Runtime;

#[test]
fn test_pipe_map() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let stream = from_iter(vec![1, 2, 3, 4, 5]);
        let pipe = map(|x: i32| x * 2);

        let result = pipe.apply(stream).collect::<Vec<_>>().await;
        assert_eq!(result, vec![2, 4, 6, 8, 10]);
    });
}

#[test]
fn test_pipe_filter() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let stream = from_iter(vec![1, 2, 3, 4, 5]);
        let pipe = pipe::filter(|x: &i32| x % 2 == 0);

        let result = pipe.apply(stream).collect::<Vec<_>>().await;
        assert_eq!(result, vec![2, 4]);
    });
}

#[test]
fn test_pipe_compose() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let stream = from_iter(vec![1, 2, 3, 4, 5]);

        // Create pipes
        let double = pipe::map(|x: i32| x * 2);
        let even_only = pipe::filter(|x: &i32| x % 2 == 0);

        // Compose pipes: first double, then filter for even numbers
        let pipe = pipe::compose(double, even_only);

        let result = pipe.apply(stream).collect::<Vec<_>>().await;
        // After doubling, all numbers are even, so all should pass the filter
        assert_eq!(result, vec![2, 4, 6, 8, 10]);
    });
}

#[test]
fn test_pipe_identity() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let stream = from_iter(vec![1, 2, 3, 4, 5]);
        let pipe = pipe::identity();

        let result = pipe.apply(stream).collect::<Vec<_>>().await;
        assert_eq!(result, vec![1, 2, 3, 4, 5]);
    });
}

#[test]
fn test_pipe_ext_compose() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let stream = from_iter(vec![1, 2, 3, 4, 5]);

        // Create pipes
        let double = pipe::map(|x: i32| x * 2);
        let to_string = pipe::map(|x: i32| x.to_string());

        // Use PipeExt to compose
        let pipe = double.compose(to_string);

        let result = pipe.apply(stream).collect::<Vec<_>>().await;
        assert_eq!(
            result,
            vec![
                "2".to_string(),
                "4".to_string(),
                "6".to_string(),
                "8".to_string(),
                "10".to_string()
            ]
        );
    });
}

#[test]
fn test_pipe_is_reusable_across_streams() {
    // The point of a named Pipe over a bare closure: build once, apply many
    // times. `apply` takes &self, so one pipe must serve many streams.
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let double = pipe::map(|x: i32| x * 2);

        let a = double.apply(from_iter(vec![1, 2, 3])).collect::<Vec<_>>().await;
        let b = double.apply(from_iter(vec![10, 20])).collect::<Vec<_>>().await;
        let c = double.apply(empty()).collect::<Vec<_>>().await;

        assert_eq!(a, vec![2, 4, 6]);
        assert_eq!(b, vec![20, 40]);
        assert_eq!(c, Vec::<i32>::new());
    });
}

#[test]
fn test_pipe_clone_shares_behaviour() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let evens = pipe::filter(|x: &i32| x % 2 == 0);
        let cloned = evens.clone();

        let via_original = evens.apply(from_iter(vec![1, 2, 3, 4])).collect::<Vec<_>>().await;
        let via_clone = cloned.apply(from_iter(vec![1, 2, 3, 4])).collect::<Vec<_>>().await;
        assert_eq!(via_original, via_clone);
        assert_eq!(via_original, vec![2, 4]);
    });
}

#[test]
fn test_pipe_new_wraps_stream_level_transforms() {
    // Pipe::new is the escape hatch for transformations that are not
    // per-element: anything Stream -> Stream, including async stages.
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        // A windowed sum: not expressible with map/filter alone.
        let pairwise_sums: Pipe<i32, i32> = Pipe::new(|s: RS2Stream<i32>| {
            s.chunks(2)
                .map(|chunk| chunk.into_iter().sum())
                .boxed()
        });

        let result = pairwise_sums
            .apply(from_iter(vec![1, 2, 3, 4, 5]))
            .collect::<Vec<_>>()
            .await;
        assert_eq!(result, vec![3, 7, 5], "pairs summed, remainder passed through");

        // An async stage wrapped as a pipe composes with the rest.
        let async_inc: Pipe<i32, i32> =
            Pipe::new(|s: RS2Stream<i32>| s.then(|x| async move { x + 1 }).boxed());
        let composed = pairwise_sums.compose(async_inc);
        let result = composed
            .apply(from_iter(vec![1, 2, 3, 4]))
            .collect::<Vec<_>>()
            .await;
        assert_eq!(result, vec![4, 8]);
    });
}

#[test]
fn test_identity_composes_as_a_no_op() {
    let rt = Runtime::new().unwrap();
    rt.block_on(async {
        let double = pipe::map(|x: i32| x * 2);
        let left = pipe::compose(pipe::identity(), double.clone());
        let right = pipe::compose(double.clone(), pipe::identity());

        let input = vec![1, 2, 3];
        let plain = double.apply(from_iter(input.clone())).collect::<Vec<_>>().await;
        let l = left.apply(from_iter(input.clone())).collect::<Vec<_>>().await;
        let r = right.apply(from_iter(input)).collect::<Vec<_>>().await;

        assert_eq!(l, plain, "identity ∘ p must equal p");
        assert_eq!(r, plain, "p ∘ identity must equal p");
    });
}

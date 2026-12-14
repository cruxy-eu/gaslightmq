//! What the README of an example tells its reader to run: the lines of its blocks of shell.

/// How a block of shell starts in a README, and how any block ends.
const SHELL_BLOCK: &str = "```sh";
const END_OF_BLOCK: &str = "```";

/// The program that [`start`](crate::Example::start) starts.
pub(crate) const GMQ: &str = "gmq";

/// What a line ends with when its program runs while the reader types the next line.
const IN_THE_BACKGROUND: &str = "&";

/// The lines that a README tells its reader to run: every line of every block of shell, as it is written.
pub(crate) fn lines_to_run(readme: &str) -> Vec<String> {
    let mut lines = Vec::new();
    let mut in_a_shell_block = false;
    for line in readme.lines().map(str::trim) {
        if in_a_shell_block {
            if line == END_OF_BLOCK {
                in_a_shell_block = false;
            } else if !line.is_empty() {
                lines.push(line.to_owned());
            }
        } else if line == SHELL_BLOCK {
            in_a_shell_block = true;
        }
    }
    lines
}

/// The arguments of `gmq` in a line that runs it, or `None` for a line that runs another program.
///
/// A line that ends in `&` runs its program in the background, which a start does anyway, so the `&` is no argument.
pub(crate) fn arguments_of_gmq(line: &str) -> Option<Vec<String>> {
    let mut words = line.split_whitespace();
    if words.next() != Some(GMQ) {
        return None;
    }
    let mut arguments: Vec<String> = words.map(str::to_owned).collect();
    if arguments.last().is_some_and(|last| last == IN_THE_BACKGROUND) {
        arguments.pop();
    }
    Some(arguments)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A README as an example writes it: one block of shell under `Run`, and a block of another kind.
    const README: &str = "\
# Scenario step by step

## Files

```
07-scenario-step-by-step/
└── rules/
```

## Run

```sh
gmq run checkout-test --scenario consumer-survives-leader-churn &
kcat -b localhost:9092 -C -t orders
```

## What happens

1. **Warm up.** The first hundred fetches pass untouched.
";

    #[test]
    fn the_lines_to_run_are_those_of_the_blocks_of_shell() {
        assert_eq!(
            lines_to_run(README),
            [
                "gmq run checkout-test --scenario consumer-survives-leader-churn &",
                "kcat -b localhost:9092 -C -t orders",
            ]
        );
    }

    #[test]
    fn a_readme_without_a_block_of_shell_tells_nothing_to_run() {
        assert_eq!(
            lines_to_run("# An example\n\n```\ngmq start\n```\n"),
            Vec::<String>::new()
        );
    }

    #[test]
    fn a_line_of_gmq_has_its_arguments_and_one_in_the_background_has_no_more() {
        assert_eq!(
            arguments_of_gmq("gmq start --simulated --world payments-world"),
            Some(vec![
                "start".to_owned(),
                "--simulated".to_owned(),
                "--world".to_owned(),
                "payments-world".to_owned()
            ])
        );
        assert_eq!(
            arguments_of_gmq("gmq run checkout-test --scenario flaky-orders &"),
            arguments_of_gmq("gmq run checkout-test --scenario flaky-orders")
        );
        assert_eq!(arguments_of_gmq("gmq start"), Some(vec!["start".to_owned()]));
    }

    #[test]
    fn a_line_of_another_program_is_no_line_of_gmq() {
        assert_eq!(arguments_of_gmq("kcat -b localhost:9092 -L"), None);
        assert_eq!(
            arguments_of_gmq("echo \"hello\" | kcat -b localhost:9092 -P -t orders"),
            None
        );
    }
}

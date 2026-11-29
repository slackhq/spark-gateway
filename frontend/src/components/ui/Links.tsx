import { Anchor as MantineAnchor, type AnchorProps } from "@mantine/core";
import { createLink, type LinkComponent } from "@tanstack/react-router";
import { forwardRef } from "react";

const MantineAnchorComponent = forwardRef<
  HTMLAnchorElement,
  Omit<AnchorProps, "href"> &
    Omit<React.ComponentPropsWithoutRef<"a">, keyof AnchorProps | "href">
>((props, ref) => {
  return <MantineAnchor ref={ref} {...props} />;
});

const CreatedAnchorComponent = createLink(MantineAnchorComponent);
const Anchor: LinkComponent<typeof MantineAnchorComponent> = (props) => {
  return <CreatedAnchorComponent preload="intent" {...props} />;
};

export { Anchor };
